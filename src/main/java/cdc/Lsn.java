package cdc;

/**
 * PostgreSQL LSN helpers. An LSN is a 64-bit WAL byte offset, usually printed
 * as two hex integers: {@code high32/low32}, for example {@code 0/16B3748}.
 */
public final class Lsn {
    private Lsn() {
    }

    public static String format(long lsn) {
        return Long.toHexString(lsn >>> 32).toUpperCase()
                + "/"
                + Long.toHexString(lsn & 0xFFFF_FFFFL).toUpperCase();
    }

    public static long parse(String value) {
        String[] parts = value.trim().split("/");
        if (parts.length != 2) {
            throw new IllegalArgumentException("Invalid LSN: " + value);
        }
        long high = Long.parseLong(parts[0], 16);
        long low = Long.parseLong(parts[1], 16);
        return (high << 32) | low;
    }
}
