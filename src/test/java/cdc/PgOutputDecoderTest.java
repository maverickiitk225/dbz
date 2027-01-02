package cdc;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PgOutputDecoderTest {

    @Test
    void decodesBeginMessage() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();
        long finalLsn = Lsn.parse("0/194A500");
        long commitTs = 789_000_000_000L;
        int xid = 1024;

        ByteBuffer buf = buildBytes(out -> {
            out.writeByte('B');
            out.writeLong(finalLsn);
            out.writeLong(commitTs);
            out.writeInt(xid);
        });

        PgOutputMessage msg = decoder.decode(buf);
        PgOutputMessage.Begin begin = assertInstanceOf(PgOutputMessage.Begin.class, msg);
        assertEquals(finalLsn, begin.finalLsn());
        assertEquals(commitTs, begin.commitTimestamp());
        assertEquals(xid, begin.transactionId());
    }

    @Test
    void decodesCommitMessage() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();
        long commitLsn = Lsn.parse("0/194A500");
        long endLsn = Lsn.parse("0/194A538");
        long commitTs = 789_000_000_000L;

        ByteBuffer buf = buildBytes(out -> {
            out.writeByte('C');
            out.writeByte(0); // flags
            out.writeLong(commitLsn);
            out.writeLong(endLsn);
            out.writeLong(commitTs);
        });

        PgOutputMessage msg = decoder.decode(buf);
        PgOutputMessage.Commit commit = assertInstanceOf(PgOutputMessage.Commit.class, msg);
        assertEquals(commitLsn, commit.commitLsn());
        assertEquals(endLsn, commit.endLsn());
        assertEquals(commitTs, commit.commitTimestamp());
    }

    @Test
    void decodesAndCachesRelationMessage() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();

        ByteBuffer buf = buildBytes(out -> {
            out.writeByte('R');
            out.writeInt(16385);
            writeCString(out, "public");
            writeCString(out, "users");
            out.writeByte('f'); // REPLICA IDENTITY FULL
            out.writeShort(3);

            out.writeByte(1);
            writeCString(out, "id");
            out.writeInt(23); // int4
            out.writeInt(-1);

            out.writeByte(0);
            writeCString(out, "name");
            out.writeInt(25); // text
            out.writeInt(-1);

            out.writeByte(0);
            writeCString(out, "email");
            out.writeInt(25); // text
            out.writeInt(-1);
        });

        PgOutputMessage msg = decoder.decode(buf);
        PgOutputMessage.Relation rel = assertInstanceOf(PgOutputMessage.Relation.class, msg);

        RelationMetadata meta = rel.metadata();
        assertEquals(16385, meta.relationId());
        assertEquals("public", meta.schema());
        assertEquals("users", meta.table());
        assertEquals('f', meta.replicaIdentity());
        assertEquals(3, meta.columns().size());
        assertTrue(meta.columns().get(0).key());
        assertEquals("id", meta.columns().get(0).name());
        assertFalse(meta.columns().get(1).key());
        assertEquals("name", meta.columns().get(1).name());

        assertEquals(meta, decoder.getRelation(16385));
    }

    @Test
    void decodesInsertWithNullAndUnchangedToast() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();

        ByteBuffer buf = buildBytes(out -> {
            out.writeByte('I');
            out.writeInt(16385);
            out.writeByte('N');
            out.writeShort(3);
            writeTextColumn(out, "1");
            out.writeByte('n');
            out.writeByte('u');
        });

        PgOutputMessage.Insert insert = assertInstanceOf(PgOutputMessage.Insert.class, decoder.decode(buf));
        assertEquals(16385, insert.relationId());
        assertEquals(List.of(
                ColumnValue.text("1"),
                ColumnValue.nullValue(),
                ColumnValue.unchangedToast()
        ), insert.newTuple());
    }

    @Test
    void decodesUpdateWithFullOldTuple() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();

        ByteBuffer buf = buildBytes(out -> {
            out.writeByte('U');
            out.writeInt(16385);
            out.writeByte('O');
            out.writeShort(2);
            writeTextColumn(out, "1");
            writeTextColumn(out, "Alice");
            out.writeByte('N');
            out.writeShort(2);
            writeTextColumn(out, "1");
            writeTextColumn(out, "Bob");
        });

        PgOutputMessage.Update update = assertInstanceOf(PgOutputMessage.Update.class, decoder.decode(buf));
        assertEquals(16385, update.relationId());
        assertEquals('O', update.oldTupleKind());
        assertEquals(List.of(ColumnValue.text("1"), ColumnValue.text("Alice")), update.oldTuple());
        assertEquals(List.of(ColumnValue.text("1"), ColumnValue.text("Bob")), update.newTuple());
    }

    @Test
    void decodesUpdateWithoutOldTuple() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();

        ByteBuffer buf = buildBytes(out -> {
            out.writeByte('U');
            out.writeInt(16385);
            out.writeByte('N');
            out.writeShort(2);
            writeTextColumn(out, "1");
            writeTextColumn(out, "Bob");
        });

        PgOutputMessage.Update update = assertInstanceOf(PgOutputMessage.Update.class, decoder.decode(buf));
        assertEquals(0, update.oldTupleKind());
        assertNull(update.oldTuple());
        assertEquals(List.of(ColumnValue.text("1"), ColumnValue.text("Bob")), update.newTuple());
    }

    @Test
    void decodesDeleteWithKeyTuple() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();

        ByteBuffer buf = buildBytes(out -> {
            out.writeByte('D');
            out.writeInt(16385);
            out.writeByte('K');
            out.writeShort(2);
            writeTextColumn(out, "1");
            out.writeByte('n');
        });

        PgOutputMessage.Delete delete = assertInstanceOf(PgOutputMessage.Delete.class, decoder.decode(buf));
        assertEquals(16385, delete.relationId());
        assertEquals('K', delete.oldTupleKind());
        assertEquals(List.of(ColumnValue.text("1"), ColumnValue.nullValue()), delete.oldTuple());
    }

    @Test
    void decodesTruncateMessageWithMultipleRelationsAndFlags() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();
        ByteBuffer buf = buildBytes(out -> {
            out.writeByte('T');
            out.writeInt(2);       // nrelids
            out.writeByte(0x03);   // bit0=CASCADE, bit1=RESTART IDENTITY
            out.writeInt(16385);
            out.writeInt(16390);
        });

        PgOutputMessage.Truncate truncate = assertInstanceOf(PgOutputMessage.Truncate.class, decoder.decode(buf));
        assertTrue(truncate.cascade());
        assertTrue(truncate.restartIdentity());
        assertEquals(List.of(16385, 16390), truncate.relationIds());
    }

    @Test
    void decodesTruncateMessageWithoutOptions() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();
        ByteBuffer buf = buildBytes(out -> {
            out.writeByte('T');
            out.writeInt(1);
            out.writeByte(0x00);
            out.writeInt(16385);
        });

        PgOutputMessage.Truncate truncate = assertInstanceOf(PgOutputMessage.Truncate.class, decoder.decode(buf));
        assertFalse(truncate.cascade());
        assertFalse(truncate.restartIdentity());
        assertEquals(List.of(16385), truncate.relationIds());
    }

    @Test
    void overwritesCachedRelationOnSchemaChange() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();

        ByteBuffer v1 = buildBytes(out -> {
            out.writeByte('R');
            out.writeInt(16385);
            writeCString(out, "public");
            writeCString(out, "users");
            out.writeByte('f');
            out.writeShort(1);
            out.writeByte(1);
            writeCString(out, "id");
            out.writeInt(23);
            out.writeInt(-1);
        });

        ByteBuffer v2 = buildBytes(out -> {
            out.writeByte('R');
            out.writeInt(16385);
            writeCString(out, "public");
            writeCString(out, "users");
            out.writeByte('f');
            out.writeShort(2);
            out.writeByte(1);
            writeCString(out, "id");
            out.writeInt(23);
            out.writeInt(-1);
            out.writeByte(0);
            writeCString(out, "role");
            out.writeInt(25);
            out.writeInt(-1);
        });

        decoder.decode(v1);
        assertEquals(1, decoder.getRelation(16385).columns().size());

        decoder.decode(v2);
        RelationMetadata updated = decoder.getRelation(16385);
        assertEquals(2, updated.columns().size());
        assertEquals("role", updated.columns().get(1).name());
    }

    @Test
    void skipsUnknownMessageType() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();
        ByteBuffer buf = buildBytes(out -> {
            out.writeByte('O'); // Origin
            out.writeLong(0L);
        });

        PgOutputMessage.Skipped skipped = assertInstanceOf(PgOutputMessage.Skipped.class, decoder.decode(buf));
        assertEquals('O', skipped.type());
    }

    @Test
    void respectsNonZeroBufferPositionAndOffset() throws IOException {
        PgOutputDecoder decoder = new PgOutputDecoder();
        byte[] raw = toBytes(out -> {
            out.writeByte(0x7F); // garbage prefix before position
            out.writeByte(0x7F);
            out.writeByte('B');
            out.writeLong(100L);
            out.writeLong(200L);
            out.writeInt(42);
        });

        // Mirrors pgJDBC's PGReplicationStream which returns a ByteBuffer with non-zero position/offset.
        ByteBuffer buf = ByteBuffer.wrap(raw, 2, raw.length - 2);
        PgOutputMessage.Begin begin = assertInstanceOf(PgOutputMessage.Begin.class, decoder.decode(buf));
        assertEquals(42, begin.transactionId());
    }

    @FunctionalInterface
    private interface ByteWriter {
        void write(DataOutputStream out) throws IOException;
    }

    private static ByteBuffer buildBytes(ByteWriter writer) throws IOException {
        return ByteBuffer.wrap(toBytes(writer));
    }

    private static byte[] toBytes(ByteWriter writer) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (DataOutputStream dos = new DataOutputStream(baos)) {
            writer.write(dos);
        }
        return baos.toByteArray();
    }

    private static void writeCString(DataOutputStream out, String value) throws IOException {
        out.write(value.getBytes(StandardCharsets.UTF_8));
        out.writeByte(0);
    }

    private static void writeTextColumn(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeByte('t');
        out.writeInt(bytes.length);
        out.write(bytes);
    }
}
