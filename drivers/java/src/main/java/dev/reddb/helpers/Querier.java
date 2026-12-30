package dev.reddb.helpers;
@FunctionalInterface
public interface Querier {
    byte[] query(String sql, Object... params);
}
