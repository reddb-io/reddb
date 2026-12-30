package dev.reddb.helpers;
public final class Helpers {
    public static final String HELPER_SPEC_VERSION = "1.0";
    private final Querier q;
    public Helpers(Querier q) { this.q = q; }
    public static Helpers of(Querier q) { return new Helpers(q); }
    public static Helpers of(dev.reddb.Conn conn) {
        return new Helpers((sql, params) -> {
            if (params == null || params.length == 0) return conn.query(sql);
            return conn.query(sql, params);
        });
    }
    public DocumentClient documents() { return new DocumentClient(q); }
    public KvClient kv() { return new KvClient(q); }
    public KvClient kv(String collection) { return new KvClient(q, collection); }
    public SecretsClient secrets(String collection) { return new SecretsClient(q, collection); }
    public QueueClient queue() { return new QueueClient(q); }
    public ScopedQueueClient queue(String name) { return new QueueClient(q).scope(name); }
    public QueueClient queues() { return new QueueClient(q); }
    public TxClient tx() { return new TxClient(q); }
}
