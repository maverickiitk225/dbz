package cdc;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.IntFunction;

/**
 * Phase 4: Converts decoded {@code pgoutput} DML messages ({@code Insert},
 * {@code Update}, {@code Delete}) plus cached {@link RelationMetadata} into
 * structured {@link ChangeEvent} records.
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
     * Maps a DML {@link PgOutputMessage} into a {@link ChangeEvent}.
     * Non-DML messages ({@code Begin}, {@code Commit}, {@code Relation},
     * {@code Skipped}) return {@link Optional#empty()}.
     */
    public Optional<ChangeEvent> map(PgOutputMessage message, int transactionId) {
        return switch (message) {
            case PgOutputMessage.Insert insert -> Optional.of(mapInsert(insert, transactionId));
            case PgOutputMessage.Update update -> Optional.of(mapUpdate(update, transactionId));
            case PgOutputMessage.Delete delete -> Optional.of(mapDelete(delete, transactionId));
            default -> Optional.empty();
        };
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
