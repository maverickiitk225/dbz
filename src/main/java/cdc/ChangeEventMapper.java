package cdc;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.IntFunction;

/**
 * Converts decoded {@code pgoutput} DML messages ({@code Insert},
 * {@code Update}, {@code Delete}, {@code Truncate}) plus cached
 * {@link RelationMetadata} into structured {@link ChangeEvent} records.
 *
 * <p>Preserves the distinction between:
 * <ul>
 *   <li>SQL {@code NULL} — emitted as {@code null} in the row map.</li>
 *   <li>Unavailable columns from a {@code 'K'} (key-only) tuple — omitted from
 *       {@code before} instead of being misreported as {@code null}.</li>
 *   <li>Unchanged TOAST values ({@code 'u'}) — emitted using
 *       {@link #UNCHANGED_TOAST_PLACEHOLDER} instead of {@code null}.</li>
 * </ul>
 */
public class ChangeEventMapper {

    public static final String UNCHANGED_TOAST_PLACEHOLDER = "__unavailable_toast__";

    private final IntFunction<RelationMetadata> relationLookup;

    public ChangeEventMapper(PgOutputDecoder decoder) {
        this(decoder::getRelation);
    }

    public ChangeEventMapper(IntFunction<RelationMetadata> relationLookup) {
        this.relationLookup = relationLookup;
    }

    /**
     * Maps single-row DML messages ({@code Insert}, {@code Update}, {@code Delete}).
     * Use {@link #mapAll(PgOutputMessage, int)} when handling messages that can emit
     * multiple events, such as multi-table {@code Truncate}.
     */
    public Optional<ChangeEvent> map(PgOutputMessage message, int transactionId) {
        return switch (message) {
            case PgOutputMessage.Insert insert -> Optional.of(mapInsert(insert, transactionId));
            case PgOutputMessage.Update update -> Optional.of(mapUpdate(update, transactionId));
            case PgOutputMessage.Delete delete -> Optional.of(mapDelete(delete, transactionId));
            default -> Optional.empty();
        };
    }

    /**
     * Maps any event-producing {@code pgoutput} message to zero, one, or many
     * {@link ChangeEvent}s. A single {@code TRUNCATE a, b} message emits one
     * {@link ChangeEvent.Operation#TRUNCATE} event per truncated relation in order.
     */
    public List<ChangeEvent> mapAll(PgOutputMessage message, int transactionId) {
        if (message instanceof PgOutputMessage.Truncate truncate) {
            return mapTruncate(truncate, transactionId);
        }
        return map(message, transactionId).map(List::of).orElseGet(List::of);
    }

    private ChangeEvent mapInsert(PgOutputMessage.Insert insert, int transactionId) {
        RelationMetadata meta = requireRelation(insert.relationId());
        Map<String, Object> after = toRowMap(meta, insert.newTuple(), false);
        return new ChangeEvent(
                ChangeEvent.Operation.INSERT,
                meta.schema(),
                meta.table(),
                transactionId,
                null,
                after
        );
    }

    private ChangeEvent mapUpdate(PgOutputMessage.Update update, int transactionId) {
        RelationMetadata meta = requireRelation(update.relationId());
        Map<String, Object> before = update.oldTuple() == null
                ? null
                : toRowMap(meta, update.oldTuple(), update.oldTupleKind() == 'K');
        Map<String, Object> after = toRowMap(meta, update.newTuple(), false);
        return new ChangeEvent(
                ChangeEvent.Operation.UPDATE,
                meta.schema(),
                meta.table(),
                transactionId,
                before,
                after
        );
    }

    private ChangeEvent mapDelete(PgOutputMessage.Delete delete, int transactionId) {
        RelationMetadata meta = requireRelation(delete.relationId());
        Map<String, Object> before = toRowMap(meta, delete.oldTuple(), delete.oldTupleKind() == 'K');
        return new ChangeEvent(
                ChangeEvent.Operation.DELETE,
                meta.schema(),
                meta.table(),
                transactionId,
                before,
                null
        );
    }

    private List<ChangeEvent> mapTruncate(PgOutputMessage.Truncate truncate, int transactionId) {
        List<ChangeEvent> events = new ArrayList<>(truncate.relationIds().size());
        for (int relationId : truncate.relationIds()) {
            RelationMetadata meta = requireRelation(relationId);
            events.add(new ChangeEvent(
                    ChangeEvent.Operation.TRUNCATE,
                    meta.schema(),
                    meta.table(),
                    transactionId,
                    null,
                    null
            ));
        }
        return List.copyOf(events);
    }

    private RelationMetadata requireRelation(int relationId) {
        RelationMetadata meta = relationLookup.apply(relationId);
        if (meta == null) {
            throw new IllegalStateException("No cached RelationMetadata for relationId=" + relationId);
        }
        return meta;
    }

    private static Map<String, Object> toRowMap(
            RelationMetadata meta,
            List<ColumnValue> tuple,
            boolean keyOnly
    ) {
        List<RelationMetadata.ColumnMetadata> columns = meta.columns();
        if (tuple.size() != columns.size()) {
            throw new IllegalStateException(
                    "Column count mismatch for " + meta.schema() + "." + meta.table()
                            + ": expected " + columns.size() + " but got " + tuple.size()
            );
        }

        Map<String, Object> row = ChangeEvent.orderedMap();
        for (int i = 0; i < columns.size(); i++) {
            RelationMetadata.ColumnMetadata col = columns.get(i);
            ColumnValue val = tuple.get(i);

            // For 'K' (key-only) tuples, PostgreSQL sends 'n' in non-key slots because
            // those columns weren't logged in WAL — they are unavailable, NOT SQL NULL.
            if (keyOnly && !col.key()) {
                continue;
            }

            switch (val.kind()) {
                case TEXT -> row.put(col.name(), val.text());
                case NULL -> row.put(col.name(), null);
                case UNCHANGED_TOAST -> row.put(col.name(), UNCHANGED_TOAST_PLACEHOLDER);
                case UNAVAILABLE -> {
                    // Omit unavailable columns rather than misreporting them as SQL NULL.
                }
            }
        }

        // LinkedHashMap allows null values (unlike Map.copyOf), preserving column order and SQL NULLs.
        return Collections.unmodifiableMap(row);
    }
}
