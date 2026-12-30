package dev.reddb
public interface Conn : AutoCloseable {
    public suspend fun queryWithOptions(sql: String, options: ReadOptions, vararg params: Any?): ByteArray =
        throw UnsupportedOperationException("CONSISTENCY_UNSUPPORTED")
    public suspend fun query(sql: String): ByteArray
    public suspend fun query(sql: String, vararg params: Any?): ByteArray
    public fun prepare(sql: String): PreparedQuery = PreparedQuery(this, sql)
    public suspend fun insert(collection: String, payload: Any)
    public suspend fun bulkInsert(collection: String, rows: List<Any?>)
    public suspend fun get(collection: String, id: String): ByteArray
    public suspend fun delete(collection: String, id: String)
    public suspend fun ping()
    public override fun close()
}
public class PreparedQuery internal constructor(
    private val conn: Conn,
    private val sql: String,
) {
    private val params = mutableListOf<Any?>()
    public fun bind(value: Any?): PreparedQuery {
        params += value
        return this
    }
    public fun bind(index: Int, value: Any?): PreparedQuery {
        require(index >= 1) { "index is 1-based" }
        while (params.size < index) {
            params += null
        }
        params[index - 1] = value
        return this
    }
    public fun clear(): PreparedQuery {
        params.clear()
        return this
    }
    public suspend fun query(): ByteArray =
        conn.query(sql, *params.toTypedArray())
}
