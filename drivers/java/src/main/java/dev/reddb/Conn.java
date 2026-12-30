package dev.reddb;
import java.util.List;
public interface Conn extends AutoCloseable {
    default byte[] queryWithOptions(String sql, ReadOptions options, Object... params) {
        throw new UnsupportedOperationException("CONSISTENCY_UNSUPPORTED");
    }
    byte[] query(String sql);
    byte[] query(String sql, Object... params);
    default PreparedStatement prepare(String sql) {
        return new PreparedStatement(this, sql);
    }
    void insert(String collection, Object payload);
    void bulkInsert(String collection, List<?> rows);
    byte[] get(String collection, String id);
    void delete(String collection, String id);
    void ping();
    @Override
    void close();
}
