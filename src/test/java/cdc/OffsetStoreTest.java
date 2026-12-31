package cdc;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.*;

class OffsetStoreTest {

    @TempDir
    Path tempDir;

    @Test
    void returnsEmptyWhenOffsetFileDoesNotExist() throws IOException {
        OffsetStore store = new OffsetStore(tempDir.resolve("missing.lsn"));
        assertEquals(OptionalLong.empty(), store.load());
    }

    @Test
    void savesAndReloadsLsnInPostgresHexFormat() throws IOException {
        Path file = tempDir.resolve("nested/cdc_slot.lsn");
        OffsetStore store = new OffsetStore(file);
        long lsn = Lsn.parse("0/194A538");

        store.save(lsn);

        assertEquals(OptionalLong.of(lsn), store.load());
        assertEquals("0/194A538", Files.readString(file).trim());
        assertFalse(Files.exists(file.resolveSibling("cdc_slot.lsn.tmp")));
    }

    @Test
    void overwritesPreviousOffsetAtomically() throws IOException {
        Path file = tempDir.resolve("cdc_slot.lsn");
        OffsetStore store = new OffsetStore(file);

        store.save(Lsn.parse("0/194A538"));
        long newer = Lsn.parse("1/00000040");
        store.save(newer);

        assertEquals(OptionalLong.of(newer), store.load());
    }

    @Test
    void returnsEmptyWhenFileIsBlank() throws IOException {
        Path file = tempDir.resolve("blank.lsn");
        Files.writeString(file, "   \n");
        OffsetStore store = new OffsetStore(file);

        assertEquals(OptionalLong.empty(), store.load());
    }
}
