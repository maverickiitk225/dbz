package cdc;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * Persists the last committed transaction's {@code endLsn} to local disk
 * using atomic write-then-rename so a crash mid-write cannot corrupt the offset file.
 */
public class OffsetStore {

    private final Path path;

    public OffsetStore(Path path) {
        this.path = Objects.requireNonNull(path, "path must not be null");
    }

    public Path path() {
        return path;
    }

    public OptionalLong load() throws IOException {
        if (!Files.exists(path)) {
            return OptionalLong.empty();
        }
        String content = Files.readString(path, StandardCharsets.UTF_8).trim();
        if (content.isEmpty()) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(Lsn.parse(content));
    }

    public void save(long lsn) throws IOException {
        Path parent = path.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        Path temp = path.resolveSibling(path.getFileName() + ".tmp");
        Files.writeString(temp, Lsn.format(lsn) + "\n", StandardCharsets.UTF_8);

        try {
            Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
