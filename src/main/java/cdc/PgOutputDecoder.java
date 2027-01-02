package cdc;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Binary decoder for PostgreSQL's {@code pgoutput} protocol (version 1, non-streaming).
 *
 * <p>Decodes {@code B} (Begin), {@code C} (Commit), {@code R} (Relation),
 * {@code I} (Insert), {@code U} (Update), {@code D} (Delete), and {@code T} (Truncate)
 * messages, and caches {@link RelationMetadata} by relation OID for downstream
 * change-event construction. Subsequent {@code R} messages for an existing OID
 * overwrite the cache automatically on schema changes ({@code ALTER TABLE}).
 */
public class PgOutputDecoder {

    private final Map<Integer, RelationMetadata> relations = new HashMap<>();

    public PgOutputMessage decode(ByteBuffer buffer) {
        if (buffer == null || !buffer.hasRemaining()) {
            throw new IllegalArgumentException("Empty pgoutput message");
        }

        ByteBuffer buf = buffer.slice().order(ByteOrder.BIG_ENDIAN);
        char type = (char) buf.get();

        return switch (type) {
            case 'B' -> decodeBegin(buf);
            case 'C' -> decodeCommit(buf);
            case 'R' -> decodeRelation(buf);
            case 'I' -> decodeInsert(buf);
            case 'U' -> decodeUpdate(buf);
            case 'D' -> decodeDelete(buf);
            case 'T' -> decodeTruncate(buf);
            default -> new PgOutputMessage.Skipped(type, "Unsupported pgoutput message type");
        };
    }

    public RelationMetadata getRelation(int relationId) {
        return relations.get(relationId);
    }

    public Map<Integer, RelationMetadata> getRelations() {
        return Collections.unmodifiableMap(relations);
    }

    // Layout: Byte1('B') | Int64(finalLsn) | Int64(commitTimestamp) | Int32(xid)
    private PgOutputMessage.Begin decodeBegin(ByteBuffer buf) {
        long finalLsn = buf.getLong();
        long commitTimestamp = buf.getLong();
        int transactionId = buf.getInt();
        return new PgOutputMessage.Begin(finalLsn, commitTimestamp, transactionId);
    }

    // Layout: Byte1('C') | Int8(flags) | Int64(commitLsn) | Int64(endLsn) | Int64(commitTimestamp)
    private PgOutputMessage.Commit decodeCommit(ByteBuffer buf) {
        buf.get(); // flags (currently unused, always 0)
        long commitLsn = buf.getLong();
        long endLsn = buf.getLong();
        long commitTimestamp = buf.getLong();
        return new PgOutputMessage.Commit(commitLsn, endLsn, commitTimestamp);
    }

    // Layout: Byte1('R') | Int32(relId) | String(schema) | String(table) | Int8(replIdent)
    //         | Int16(colCount) | [ Int8(flags) | String(colName) | Int32(typeOid) | Int32(typeMod) ]*
    private PgOutputMessage.Relation decodeRelation(ByteBuffer buf) {
        int relationId = buf.getInt();
        String schema = readCString(buf);
        String table = readCString(buf);
        char replicaIdentity = (char) buf.get();
        int columnCount = Short.toUnsignedInt(buf.getShort());

        List<RelationMetadata.ColumnMetadata> columns = new ArrayList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            byte flags = buf.get();
            boolean isKey = (flags & 1) != 0;
            String columnName = readCString(buf);
            int typeOid = buf.getInt();
            int typeModifier = buf.getInt();
            columns.add(new RelationMetadata.ColumnMetadata(columnName, typeOid, typeModifier, isKey));
        }

        RelationMetadata metadata = new RelationMetadata(
                relationId,
                schema,
                table,
                replicaIdentity,
                List.copyOf(columns)
        );
        relations.put(relationId, metadata);
        return new PgOutputMessage.Relation(metadata);
    }

    // Layout: Byte1('I') | Int32(relId) | Byte1('N') | TupleData(newTuple)
    private PgOutputMessage.Insert decodeInsert(ByteBuffer buf) {
        int relationId = buf.getInt();
        char tag = (char) buf.get();
        if (tag != 'N') {
            throw new IllegalArgumentException("Expected 'N' marker in Insert message, got '" + tag + "'");
        }
        List<ColumnValue> newTuple = readTupleData(buf);
        return new PgOutputMessage.Insert(relationId, newTuple);
    }

    // Layout: Byte1('U') | Int32(relId) | [ Byte1('K'|'O') | TupleData(oldTuple) ]? | Byte1('N') | TupleData(newTuple)
    private PgOutputMessage.Update decodeUpdate(ByteBuffer buf) {
        int relationId = buf.getInt();
        char tag = (char) buf.get();

        char oldTupleKind = 0;
        List<ColumnValue> oldTuple = null;
        if (tag == 'K' || tag == 'O') {
            oldTupleKind = tag;
            oldTuple = readTupleData(buf);
            tag = (char) buf.get();
        }

        if (tag != 'N') {
            throw new IllegalArgumentException("Expected 'N' marker in Update message, got '" + tag + "'");
        }
        List<ColumnValue> newTuple = readTupleData(buf);
        return new PgOutputMessage.Update(relationId, oldTupleKind, oldTuple, newTuple);
    }

    // Layout: Byte1('D') | Int32(relId) | Byte1('K'|'O') | TupleData(oldTuple)
    private PgOutputMessage.Delete decodeDelete(ByteBuffer buf) {
        int relationId = buf.getInt();
        char oldTupleKind = (char) buf.get();
        if (oldTupleKind != 'K' && oldTupleKind != 'O') {
            throw new IllegalArgumentException("Expected 'K' or 'O' marker in Delete message, got '" + oldTupleKind + "'");
        }
        List<ColumnValue> oldTuple = readTupleData(buf);
        return new PgOutputMessage.Delete(relationId, oldTupleKind, oldTuple);
    }

    // Layout: Byte1('T') | Int32(nrelids) | Int8(options: bit0=CASCADE, bit1=RESTART IDENTITY) | Int32(relId)*
    private PgOutputMessage.Truncate decodeTruncate(ByteBuffer buf) {
        int relationCount = buf.getInt();
        if (relationCount < 0) {
            throw new IllegalArgumentException("Invalid relation count in Truncate message: " + relationCount);
        }
        byte options = buf.get();
        boolean cascade = (options & 1) != 0;
        boolean restartIdentity = (options & 2) != 0;

        List<Integer> relationIds = new ArrayList<>(relationCount);
        for (int i = 0; i < relationCount; i++) {
            relationIds.add(buf.getInt());
        }
        return new PgOutputMessage.Truncate(cascade, restartIdentity, List.copyOf(relationIds));
    }

    // Layout: Int16(colCount) | [ Byte1('n') | Byte1('u') | (Byte1('t') | Int32(len) | Byte[len]) ]*
    private static List<ColumnValue> readTupleData(ByteBuffer buf) {
        int columnCount = Short.toUnsignedInt(buf.getShort());
        List<ColumnValue> values = new ArrayList<>(columnCount);

        for (int i = 0; i < columnCount; i++) {
            char kind = (char) buf.get();
            ColumnValue value = switch (kind) {
                case 'n' -> ColumnValue.nullValue();
                case 'u' -> ColumnValue.unchangedToast();
                case 't' -> ColumnValue.text(readLengthPrefixedText(buf));
                default -> throw new IllegalArgumentException("Unsupported TupleData column kind: '" + kind + "'");
            };
            values.add(value);
        }

        return List.copyOf(values);
    }

    private static String readLengthPrefixedText(ByteBuffer buf) {
        int length = buf.getInt();
        if (length < 0 || length > buf.remaining()) {
            throw new IllegalArgumentException("Invalid column length: " + length + " (remaining=" + buf.remaining() + ")");
        }
        byte[] bytes = new byte[length];
        buf.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static String readCString(ByteBuffer buf) {
        int start = buf.position();
        while (buf.hasRemaining()) {
            if (buf.get() == 0) {
                int length = buf.position() - start - 1;
                byte[] bytes = new byte[length];
                buf.position(start);
                buf.get(bytes);
                buf.get(); // consume the trailing 0x00 byte
                return new String(bytes, StandardCharsets.UTF_8);
            }
        }
        throw new IllegalArgumentException("Unterminated C-string in pgoutput message");
    }
}
