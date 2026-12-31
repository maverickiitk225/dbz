package cdc;

import java.util.List;

/**
 * Table metadata learned from a pgoutput Relation message.
 * pgoutput sends this before the first DML for a relation, and again if the
 * table definition changes. The client must remember it.
 */
public record RelationMetadata(
        int relationId,
        String schema,
        String table,
        char replicaIdentity,
        List<ColumnMetadata> columns
) {
    public record ColumnMetadata(
            String name,
            int typeOid,
            int typeModifier,
            boolean key
    ) {
    }
}
