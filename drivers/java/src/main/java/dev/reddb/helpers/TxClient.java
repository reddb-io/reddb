package dev.reddb.helpers;
public final class TxClient {
    private final Querier q;
    private boolean inCallback;
    TxClient(Querier q) { this.q = q; }
    public void begin() {
        q.query("BEGIN");
    }
    public void commit() {
        q.query("COMMIT");
    }
    public void rollback() {
        q.query("ROLLBACK");
    }
    @FunctionalInterface
    public interface TxBody {
        void apply(TxClient tx) throws Exception;
    }
    public void run(TxBody body) {
        if (inCallback) {
            throw new HelperException.InvalidArgument(
                "tx.run does not support nesting; use SAVEPOINT via conn.query directly");
        }
        inCallback = true;
        try {
            begin();
            try {
                body.apply(this);
            } catch (RuntimeException re) {
                safeRollback();
                throw re;
            } catch (Exception checked) {
                safeRollback();
                throw new RuntimeException(checked);
            }
            commit();
        } finally {
            inCallback = false;
        }
    }
    private void safeRollback() {
        try { rollback(); } catch (RuntimeException ignored) { /* best effort */ }
    }
}
