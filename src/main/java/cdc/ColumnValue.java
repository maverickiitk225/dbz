package cdc;

/**
 * One decoded column from a pgoutput TupleData section.
 *
 * <p>SQL NULL, an unchanged TOAST marker, and a missing value are different:
 * <ul>
 *   <li>{@link Kind#NULL} means the column was present and stored SQL NULL.</li>
 *   <li>{@link Kind#UNCHANGED_TOAST} means PostgreSQL omitted a large unchanged
 *       value. The previous value still exists in the database; it was just not
 *       resent.</li>
 *   <li>{@link Kind#UNAVAILABLE} is used by this engine when replica identity
 *       did not include the column, so PostgreSQL never sent it.</li>
 * </ul>
 */
public record ColumnValue(Kind kind, String text) {
    public enum Kind {
        TEXT,
        NULL,
        UNCHANGED_TOAST,
        UNAVAILABLE
    }

    public static ColumnValue text(String value) {
        return new ColumnValue(Kind.TEXT, value);
    }

    public static ColumnValue nullValue() {
        return new ColumnValue(Kind.NULL, null);
    }

    public static ColumnValue unchangedToast() {
        return new ColumnValue(Kind.UNCHANGED_TOAST, null);
    }

    public static ColumnValue unavailable() {
        return new ColumnValue(Kind.UNAVAILABLE, null);
    }

    public boolean isUnavailable() {
        return kind == Kind.UNAVAILABLE || kind == Kind.UNCHANGED_TOAST;
    }
}
