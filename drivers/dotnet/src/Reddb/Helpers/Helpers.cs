using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Reddb.Helpers;

/// <summary>
/// Minimal contract helpers need. Tests pass fakes that record SQL.
/// IConn instances are adapted via <see cref="Helpers.For(IConn)"/>.
/// </summary>
public interface IQuerier
{
    ValueTask<ReadOnlyMemory<byte>> QueryAsync(
        string sql, object?[] args, CancellationToken cancellationToken = default);
}

/// <summary>Typed helper errors mirroring Go/Java/Python.</summary>
public class HelperException : Exception
{
    public HelperException(string message) : base(message) { }

    public sealed class InvalidArgument : HelperException
    {
        public InvalidArgument(string message) : base(message) { }
    }
    public sealed class NotFound : HelperException
    {
        public NotFound(string message) : base(message) { }
    }
    public sealed class InvalidResponse : HelperException
    {
        public InvalidResponse(string message) : base(message) { }
    }
    public sealed class QueueHandlerTimeout : HelperException
    {
        public QueueHandlerTimeout(string message) : base(message) { }
    }
}

public sealed record InsertResult(long Affected, string Rid, IReadOnlyDictionary<string, object?>? Item);

/// <summary>
/// Spec envelope for delete helpers (SDK Helper Spec v1.0 §4.5 / §5.4).
/// <see cref="Deleted"/> reports whether anything was actually removed
/// (<see cref="Affected"/> &gt; 0). A delete of a missing item returns
/// <c>{ Affected = 0, Deleted = false }</c> rather than NOT_FOUND.
/// </summary>
public sealed record DeleteResult(long Affected, bool Deleted)
{
    public DeleteResult(long Affected) : this(Affected, Affected > 0) { }
}

public sealed record ExistsResult(bool Exists);
public sealed record ListResult(IReadOnlyList<IReadOnlyDictionary<string, object?>> Items, string? NextCursor = null);
public sealed record QueuePushResult(long Affected, string? Rid);
public sealed record QueueMessage(
    string MessageId,
    string DeliveryId,
    object? Payload,
    string? Consumer,
    long DeliveryCount,
    IReadOnlyDictionary<string, object?> Raw);

/// <summary>
/// Groups the rich namespaces (<see cref="Documents"/>, <see cref="Kv"/>,
/// <see cref="Queue()"/>, <see cref="Tx"/>) bound to a single transport.
/// Stateless — safe to construct per call. Mirrors
/// <c>drivers/go/helpers.go</c>.
/// </summary>
public sealed class Helpers
{
    /// <summary>
    /// SDK Helper Spec revision this driver satisfies. Cross-driver CI
    /// dashboards assert against this constant per spec §14.
    /// </summary>
    public const string HelperSpecVersion = "1.0";

    private readonly IQuerier _q;

    public Helpers(IQuerier q) { _q = q; }

    /// <summary>Wrap an <see cref="IConn"/> with the helper surface.</summary>
    public static Helpers For(IConn conn) => new(new ConnQuerier(conn));

    public DocumentClient Documents() => new(_q);
    public KvClient Kv(string collection = "kv_default") => new(_q, collection);
    public SecretsClient Secrets(string collection) => new(_q, collection);
    public QueueClient Queue() => new(_q);
    public ScopedQueueClient Queue(string name) => Queue().Scope(name);

    /// <summary>
    /// Alias for <see cref="Queue()"/> matching the spec namespace name
    /// (<c>queues.*</c>). Both forms return the same client.
    /// </summary>
    public QueueClient Queues() => Queue();

    /// <summary>
    /// Transaction namespace client implementing <c>tx.begin</c>,
    /// <c>tx.commit</c>, <c>tx.rollback</c> (SDK Helper Spec §7).
    /// </summary>
    public TxClient Tx() => new(_q);

    private sealed class ConnQuerier : IQuerier
    {
        private readonly IConn _c;
        public ConnQuerier(IConn c) { _c = c; }
        public ValueTask<ReadOnlyMemory<byte>> QueryAsync(
            string sql, object?[] args, CancellationToken ct = default)
            => args is null || args.Length == 0
                ? _c.QueryAsync(sql, ct)
                : _c.QueryAsync(sql, args);
    }
}

public sealed class SecretsClient
{
    private readonly IQuerier _q;
    public SecretsClient(IQuerier q, string collection)
    {
        ValidatePart(collection, "vault collection");
        _q = q;
        Collection = collection;
    }

    public string Collection { get; }

    public async ValueTask PutAsync(
        string key, object? value, CancellationToken ct = default)
    {
        string path = Path(key);
        await _q.QueryAsync($"VAULT PUT {path} = {Sql.KvValueLiteral(value)}",
            Array.Empty<object?>(), ct).ConfigureAwait(false);
    }

    public ValueTask<IReadOnlyDictionary<string, object?>?> GetAsync(
        string key, CancellationToken ct = default) => ReadAsync("GET", key, ct);

    public ValueTask<IReadOnlyDictionary<string, object?>?> RevealAsync(
        string key, CancellationToken ct = default) => ReadAsync("REVEAL", key, ct);

    private async ValueTask<IReadOnlyDictionary<string, object?>?> ReadAsync(
        string verb, string key, CancellationToken ct)
    {
        var body = await _q.QueryAsync($"VAULT {verb} {Path(key)}",
            Array.Empty<object?>(), ct).ConfigureAwait(false);
        var (row, _) = Sql.FirstRow(body.Span);
        return row;
    }

    private string Path(string key)
    {
        ValidatePart(key, "vault key");
        return $"{Collection}.{key}";
    }

    private static void ValidatePart(string value, string label)
    {
        if (string.IsNullOrEmpty(value)
            || value.Any(ch => !(char.IsAsciiLetterOrDigit(ch) || ch is '_' or '.')))
            throw new HelperException.InvalidArgument($"invalid {label}");
    }
}

public sealed class DocumentClient
{
    private readonly IQuerier _q;
    internal DocumentClient(IQuerier q) { _q = q; }

    public sealed class ListOptions
    {
        public int Limit { get; set; }
        public string? OrderBy { get; set; }
        public string? Filter { get; set; }
    }

    public async ValueTask<InsertResult> InsertAsync(
        string collection, IDictionary<string, object?> document,
        CancellationToken ct = default)
    {
        if (document is null)
            throw new HelperException.InvalidArgument("documents.insert document must be an object");
        await EnsureCollectionAsync(collection, ct).ConfigureAwait(false);
        string sql = $"INSERT INTO {Sql.IdentifierPath(collection)} DOCUMENT VALUES ({Sql.JsonInlineLiteral(document)}) RETURNING *";
        var body = await _q.QueryAsync(sql, Array.Empty<object?>(), ct).ConfigureAwait(false);
        var (row, affected) = Sql.FirstRow(body.Span);
        if (row is null || !row.TryGetValue("rid", out var rid) || rid is null)
            throw new HelperException.InvalidResponse("documents.insert expected one returned item with rid");
        if (affected == 0L) affected = 1L;
        return new InsertResult(affected, Sql.RidString(rid)!, row);
    }

    public async ValueTask<IReadOnlyDictionary<string, object?>> GetAsync(
        string collection, string rid, CancellationToken ct = default)
    {
        string sql = $"SELECT * FROM {Sql.IdentifierPath(collection)} WHERE rid = $1 LIMIT 1";
        var body = await _q.QueryAsync(sql, new object?[] { rid }, ct).ConfigureAwait(false);
        var (row, _) = Sql.FirstRow(body.Span);
        if (row is null) throw new HelperException.NotFound($"document \"{rid}\" was not found");
        return row;
    }

    public async ValueTask<ListResult> ListAsync(
        string collection, ListOptions? opts = null, CancellationToken ct = default)
    {
        opts ??= new ListOptions();
        int limit = Sql.NormalizeLimit(opts.Limit);
        string order = string.IsNullOrEmpty(opts.OrderBy) ? "rid ASC" : opts.OrderBy!;
        string where = string.IsNullOrEmpty(opts.Filter) ? "" : " WHERE " + opts.Filter;
        string sql = $"SELECT * FROM {Sql.IdentifierPath(collection)}{where} ORDER BY {order} LIMIT {limit}";
        var body = await _q.QueryAsync(sql, Array.Empty<object?>(), ct).ConfigureAwait(false);
        return new ListResult(Sql.AllRows(body.Span));
    }

    public async ValueTask<IReadOnlyDictionary<string, object?>> PatchAsync(
        string collection, string rid, IDictionary<string, object?> patch,
        CancellationToken ct = default)
    {
        if (patch is null)
            throw new HelperException.InvalidArgument("documents.patch patch must be an object");
        if (patch.Count == 0)
            throw new HelperException.InvalidArgument("documents.patch patch must be a non-empty object");
        var parts = new List<string>(patch.Count);
        foreach (var kv in patch)
        {
            if (kv.Key.Contains('/'))
                throw new HelperException.InvalidArgument(
                    "documents.patch currently accepts top-level document fields");
            parts.Add($"{Sql.Identifier(kv.Key)} = {Sql.ValueLiteral(kv.Value)}");
        }
        string sql = $"UPDATE {Sql.IdentifierPath(collection)} SET {string.Join(", ", parts)} WHERE rid = $1 RETURNING *";
        var body = await _q.QueryAsync(sql, new object?[] { rid }, ct).ConfigureAwait(false);
        var (row, _) = Sql.FirstRow(body.Span);
        if (row is null) throw new HelperException.NotFound($"document \"{rid}\" was not found");
        return row;
    }

    public async ValueTask<DeleteResult> DeleteAsync(
        string collection, string rid, CancellationToken ct = default)
    {
        string sql = $"DELETE FROM {Sql.IdentifierPath(collection)} WHERE rid = $1";
        var body = await _q.QueryAsync(sql, new object?[] { rid }, ct).ConfigureAwait(false);
        return new DeleteResult(Sql.AffectedFromBody(body.Span));
    }

    private async ValueTask EnsureCollectionAsync(string collection, CancellationToken ct)
    {
        try
        {
            await _q.QueryAsync($"CREATE DOCUMENT {Sql.IdentifierPath(collection)}",
                Array.Empty<object?>(), ct).ConfigureAwait(false);
        }
        catch (Exception e) when (e.Message?.Contains("already exists") == true)
        {
            // already exists is fine
        }
    }
}

public sealed class KvClient
{
    private readonly IQuerier _q;
    public string Collection { get; }

    internal KvClient(IQuerier q, string collection) { _q = q; Collection = collection; }

    public sealed class SetOptions
    {
        public string? Collection { get; set; }
        public IReadOnlyList<string>? Tags { get; set; }
        public long ExpireMs { get; set; }
    }

    public sealed class ListOpts
    {
        public string? Collection { get; set; }
        public int Limit { get; set; }
        public string? Prefix { get; set; }
    }

    public ValueTask SetAsync(string key, object? value, SetOptions? opts = null, CancellationToken ct = default)
        => PutAsync(key, value, opts, ct);

    public async ValueTask PutAsync(string key, object? value, SetOptions? opts = null, CancellationToken ct = default)
    {
        opts ??= new SetOptions();
        string coll = string.IsNullOrEmpty(opts.Collection) ? Collection : opts.Collection!;
        string lit = Sql.KvValueLiteral(value);
        string expire = opts.ExpireMs > 0 ? $" EXPIRE {opts.ExpireMs} ms" : "";
        string tagClause = "";
        if (opts.Tags is { Count: > 0 } tags)
            tagClause = " TAGS [" + string.Join(", ", tags.Select(Sql.KvTagLiteral)) + "]";
        string path = Sql.KvPath(coll, key);
        await _q.QueryAsync($"KV PUT {path} = {lit}{expire}{tagClause}", Array.Empty<object?>(), ct)
            .ConfigureAwait(false);
    }

    public async ValueTask<object?> GetAsync(string key, string? collection = null, CancellationToken ct = default)
    {
        string coll = string.IsNullOrEmpty(collection) ? Collection : collection!;
        string path = Sql.KvPath(coll, key);
        var body = await _q.QueryAsync($"KV GET {path}", Array.Empty<object?>(), ct).ConfigureAwait(false);
        var (row, _) = Sql.FirstRow(body.Span);
        if (row is null) return null;
        row.TryGetValue("value", out var v);
        return v;
    }

    public async ValueTask<ExistsResult> ExistsAsync(string key, string? collection = null, CancellationToken ct = default)
        => new(await GetAsync(key, collection, ct).ConfigureAwait(false) is not null);

    public async ValueTask<DeleteResult> DeleteAsync(string key, string? collection = null, CancellationToken ct = default)
    {
        string coll = string.IsNullOrEmpty(collection) ? Collection : collection!;
        string path = Sql.KvPath(coll, key);
        var body = await _q.QueryAsync($"KV DELETE {path}", Array.Empty<object?>(), ct).ConfigureAwait(false);
        return new DeleteResult(Sql.AffectedFromBody(body.Span));
    }

    public async ValueTask<ListResult> ListAsync(ListOpts? opts = null, CancellationToken ct = default)
    {
        opts ??= new ListOpts();
        string coll = string.IsNullOrEmpty(opts.Collection) ? Collection : opts.Collection!;
        int limit = Sql.NormalizeLimit(opts.Limit);
        string sql = $"SELECT key, value FROM {Sql.Identifier(coll)} ORDER BY key ASC LIMIT {limit}";
        var body = await _q.QueryAsync(sql, Array.Empty<object?>(), ct).ConfigureAwait(false);
        var rows = Sql.AllRows(body.Span);
        if (!string.IsNullOrEmpty(opts.Prefix))
        {
            rows = rows.Where(r => r.TryGetValue("key", out var k) && k is string s && s.StartsWith(opts.Prefix!)).ToList();
        }
        return new ListResult(rows);
    }
}

public sealed class QueueClient
{
    private readonly IQuerier _q;
    internal QueueClient(IQuerier q) { _q = q; }

    public ScopedQueueClient Scope(string name)
    {
        Sql.AssertIdentifier(name, "queue name");
        return new ScopedQueueClient(this, name);
    }

    public sealed class PushOptions
    {
        public int? Priority { get; set; }
    }

    /// <summary>
    /// Create a queue if it doesn't already exist (spec §6.1, idempotent).
    /// </summary>
    public async ValueTask CreateAsync(string name, CancellationToken ct = default)
    {
        Sql.AssertIdentifier(name, "queue name");
        await _q.QueryAsync($"CREATE QUEUE IF NOT EXISTS {Sql.Identifier(name)}",
            Array.Empty<object?>(), ct).ConfigureAwait(false);
    }

    public async ValueTask<QueuePushResult> PushAsync(
        string queue, object? value, PushOptions? opts = null, CancellationToken ct = default)
    {
        Sql.AssertIdentifier(queue, "queue name");
        opts ??= new PushOptions();
        string lit = Sql.QueueValueLiteral(value);
        string priority = opts.Priority is null ? "" : $" PRIORITY {opts.Priority}";
        string sql = $"QUEUE PUSH {Sql.Identifier(queue)} {lit}{priority}";
        var body = await _q.QueryAsync(sql, Array.Empty<object?>(), ct).ConfigureAwait(false);
        long affected = Sql.AffectedFromBody(body.Span);
        if (affected == 0L) affected = 1L;
        var (row, _) = Sql.FirstRow(body.Span);
        string? rid = row is null ? null : (row.TryGetValue("rid", out var r) ? Sql.RidString(r) : null);
        return new QueuePushResult(affected, rid);
    }

    public ValueTask<IReadOnlyList<object?>> PopAsync(string queue, int? count = null, CancellationToken ct = default)
        => FetchAsync("POP", queue, count, ct);

    public ValueTask<IReadOnlyList<object?>> PeekAsync(string queue, int? count = null, CancellationToken ct = default)
        => FetchAsync("PEEK", queue, count, ct);

    private async ValueTask<IReadOnlyList<object?>> FetchAsync(string verb, string queue, int? count, CancellationToken ct)
    {
        Sql.AssertIdentifier(queue, "queue name");
        string suffix = "";
        if (count is not null)
        {
            if (count < 0)
                throw new HelperException.InvalidArgument("queue count must be a non-negative integer");
            suffix = $" COUNT {count}";
        }
        var body = await _q.QueryAsync($"QUEUE {verb} {Sql.Identifier(queue)}{suffix}",
            Array.Empty<object?>(), ct).ConfigureAwait(false);
        var rows = Sql.AllRows(body.Span);
        var out_ = new List<object?>(rows.Count);
        foreach (var row in rows)
        {
            row.TryGetValue("payload", out var p);
            out_.Add(p);
        }
        return out_;
    }

    public async ValueTask<long> LenAsync(string queue, CancellationToken ct = default)
    {
        Sql.AssertIdentifier(queue, "queue name");
        var body = await _q.QueryAsync($"QUEUE LEN {Sql.Identifier(queue)}",
            Array.Empty<object?>(), ct).ConfigureAwait(false);
        var (row, _) = Sql.FirstRow(body.Span);
        if (row is null) return 0L;
        if (!row.TryGetValue("len", out var v) || v is null) return 0L;
        return v switch
        {
            long l => l,
            int i => i,
            double d => (long)d,
            float f => (long)f,
            decimal m => (long)m,
            JsonElement je => je.ValueKind == JsonValueKind.Number ? je.GetInt64() : 0L,
            _ => 0L,
        };
    }

    public async ValueTask<DeleteResult> PurgeAsync(string queue, CancellationToken ct = default)
    {
        Sql.AssertIdentifier(queue, "queue name");
        var body = await _q.QueryAsync($"QUEUE PURGE {Sql.Identifier(queue)}",
            Array.Empty<object?>(), ct).ConfigureAwait(false);
        return new DeleteResult(Sql.AffectedFromBody(body.Span));
    }

    /// <summary>
    /// Options for <see cref="ReadWaitAsync"/>.
    /// </summary>
    public sealed class ReadWaitOptions
    {
        /// <summary>Optional consumer group name.</summary>
        public string? Group { get; set; }
        /// <summary>Optional max messages to deliver. Server default = 1.</summary>
        public int? Count { get; set; }
    }

    /// <summary>
    /// Live <c>QUEUE READ … WAIT &lt;ms&gt;</c> helper (PRD #718 / #725).
    /// Blocks until a message is available for <paramref name="consumer"/>
    /// on <paramref name="queue"/>, the wait budget elapses, or the
    /// server cancels. Timeout returns an empty list — same shape as
    /// an empty <see cref="PopAsync"/>; never throws. <paramref name="wait"/>
    /// must be specified — there is no infinite-wait default.
    /// Cancellation and cap rejection surface as transport exceptions.
    /// </summary>
    public async ValueTask<IReadOnlyList<object?>> ReadWaitAsync(
        string queue,
        string consumer,
        TimeSpan wait,
        ReadWaitOptions? opts = null,
        CancellationToken ct = default)
    {
        Sql.AssertIdentifier(queue, "queue name");
        Sql.AssertIdentifier(consumer, "consumer name");
        if (wait < TimeSpan.Zero)
        {
            throw new HelperException.InvalidArgument(
                "queue ReadWait requires a non-negative wait duration (no infinite wait)");
        }
        opts ??= new ReadWaitOptions();
        string groupClause = "";
        if (!string.IsNullOrEmpty(opts.Group))
        {
            Sql.AssertIdentifier(opts.Group!, "group name");
            groupClause = $" GROUP {Sql.Identifier(opts.Group!)}";
        }
        string countClause = "";
        if (opts.Count is not null)
        {
            if (opts.Count < 0)
                throw new HelperException.InvalidArgument(
                    "queue count must be a non-negative integer");
            countClause = $" COUNT {opts.Count}";
        }
        long waitMs = (long)wait.TotalMilliseconds;
        string sql = $"QUEUE READ {Sql.Identifier(queue)}{groupClause} CONSUMER {Sql.Identifier(consumer)}{countClause} WAIT {waitMs}ms";
        var body = await _q.QueryAsync(sql, Array.Empty<object?>(), ct).ConfigureAwait(false);
        var rows = Sql.AllRows(body.Span);
        var out_ = new List<object?>(rows.Count);
        foreach (var row in rows)
        {
            row.TryGetValue("payload", out var p);
            out_.Add(p);
        }
        return out_;
    }

    internal async ValueTask<IReadOnlyList<QueueMessage>> ReadWaitEntriesAsync(
        string queue,
        string consumer,
        TimeSpan wait,
        ReadWaitOptions? opts = null,
        CancellationToken ct = default)
    {
        Sql.AssertIdentifier(queue, "queue name");
        Sql.AssertIdentifier(consumer, "consumer name");
        if (wait < TimeSpan.Zero)
            throw new HelperException.InvalidArgument(
                "queue ReadWait requires a non-negative wait duration (no infinite wait)");
        opts ??= new ReadWaitOptions();
        string groupClause = "";
        if (!string.IsNullOrEmpty(opts.Group))
        {
            Sql.AssertIdentifier(opts.Group!, "group name");
            groupClause = $" GROUP {Sql.Identifier(opts.Group!)}";
        }
        string countClause = "";
        if (opts.Count is not null)
        {
            if (opts.Count < 0)
                throw new HelperException.InvalidArgument(
                    "queue count must be a non-negative integer");
            countClause = $" COUNT {opts.Count}";
        }
        long waitMs = (long)wait.TotalMilliseconds;
        string sql = $"QUEUE READ {Sql.Identifier(queue)}{groupClause} CONSUMER {Sql.Identifier(consumer)}{countClause} WAIT {waitMs}ms";
        var body = await _q.QueryAsync(sql, Array.Empty<object?>(), ct).ConfigureAwait(false);
        var rows = Sql.AllRows(body.Span);
        var messages = new List<QueueMessage>(rows.Count);
        foreach (var row in rows)
        {
            row.TryGetValue("message_id", out var messageId);
            row.TryGetValue("delivery_id", out var deliveryId);
            row.TryGetValue("payload", out var payload);
            row.TryGetValue("consumer", out var deliveredConsumer);
            row.TryGetValue("delivery_count", out var deliveryCount);
            messages.Add(new QueueMessage(
                Convert.ToString(messageId) ?? "",
                Convert.ToString(deliveryId) ?? "",
                payload,
                Convert.ToString(deliveredConsumer),
                ToInt64(deliveryCount),
                row));
        }
        return messages;
    }

    internal async ValueTask AckAsync(
        string queue, string deliveryId, CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(deliveryId))
            throw new HelperException.InvalidArgument("queue delivery_id must be non-empty");
        await _q.QueryAsync(
            $"QUEUE ACK {Sql.Identifier(queue)} WITH delivery_id = {Sql.KvTagLiteral(deliveryId)}",
            Array.Empty<object?>(), ct).ConfigureAwait(false);
    }

    internal async ValueTask NackAsync(
        string queue, string deliveryId, string? delay = null, CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(deliveryId))
            throw new HelperException.InvalidArgument("queue delivery_id must be non-empty");
        string delayClause = "";
        if (!string.IsNullOrEmpty(delay))
        {
            if (!System.Text.RegularExpressions.Regex.IsMatch(
                    delay, @"^\d+(?:\.\d+)?(?:ms|s|sec|secs|m|min|mins|h|hr|hrs|d|day|days)?$"))
                throw new HelperException.InvalidArgument("invalid queue retry delay");
            delayClause = $" WITH DELAY {delay}";
        }
        await _q.QueryAsync(
            $"QUEUE NACK {Sql.Identifier(queue)} WITH delivery_id = {Sql.KvTagLiteral(deliveryId)}{delayClause}",
            Array.Empty<object?>(), ct).ConfigureAwait(false);
    }

    internal async ValueTask ExtendAsync(
        string queue, string deliveryId, CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(deliveryId))
            throw new HelperException.InvalidArgument("queue delivery_id must be non-empty");
        await _q.QueryAsync(
            $"QUEUE EXTEND {Sql.Identifier(queue)} WITH delivery_id = {Sql.KvTagLiteral(deliveryId)}",
            Array.Empty<object?>(), ct).ConfigureAwait(false);
    }

    private static long ToInt64(object? value) => value switch
    {
        long v => v,
        int v => v,
        double v => (long)v,
        JsonElement v when v.ValueKind == JsonValueKind.Number => v.GetInt64(),
        _ => 0,
    };
}

public sealed class ScopedQueueClient
{
    private readonly QueueClient _queue;
    internal ScopedQueueClient(QueueClient queue, string name)
    {
        _queue = queue;
        Name = name;
    }

    public string Name { get; }

    public ValueTask<QueuePushResult> PushAsync(
        object? value, QueueClient.PushOptions? opts = null, CancellationToken ct = default)
        => _queue.PushAsync(Name, value, opts, ct);

    public ValueTask<IReadOnlyList<object?>> PopAsync(
        int? count = null, CancellationToken ct = default)
        => _queue.PopAsync(Name, count, ct);

    public ValueTask<IReadOnlyList<object?>> PeekAsync(
        int? count = null, CancellationToken ct = default)
        => _queue.PeekAsync(Name, count, ct);

    public ValueTask<long> LenAsync(CancellationToken ct = default)
        => _queue.LenAsync(Name, ct);

    public ValueTask<DeleteResult> PurgeAsync(CancellationToken ct = default)
        => _queue.PurgeAsync(Name, ct);

    public ValueTask<IReadOnlyList<QueueMessage>> ReadWaitAsync(
        string consumer,
        TimeSpan wait,
        QueueClient.ReadWaitOptions? opts = null,
        CancellationToken ct = default)
        => _queue.ReadWaitEntriesAsync(Name, consumer, wait, opts, ct);

    public ValueTask AckAsync(string deliveryId, CancellationToken ct = default)
        => _queue.AckAsync(Name, deliveryId, ct);

    public ValueTask NackAsync(
        string deliveryId, string? delay = null, CancellationToken ct = default)
        => _queue.NackAsync(Name, deliveryId, delay, ct);

    public ValueTask ExtendAsync(string deliveryId, CancellationToken ct = default)
        => _queue.ExtendAsync(Name, deliveryId, ct);

    public QueueConsumer Consumer(QueueConsumerOptions options) => new(this, options);
}

public sealed class QueueConsumerOptions
{
    public required string Consumer { get; init; }
    public string? Group { get; init; }
    public TimeSpan Wait { get; init; } = TimeSpan.FromSeconds(30);
    public string? RetryDelay { get; init; }
    public int Concurrency { get; init; } = 1;
    public QueueReceiveBackoffOptions ReceiveBackoff { get; init; } = new();
    public TimeSpan? LeaseHeartbeat { get; init; }
    public TimeSpan? HandlerTimeout { get; init; }
    public required Func<QueueMessage, CancellationToken, ValueTask> Handler { get; init; }
    public Func<Exception, QueueMessage?, CancellationToken, ValueTask>? OnError { get; init; }
}

public sealed class QueueReceiveBackoffOptions
{
    public TimeSpan Initial { get; init; } = TimeSpan.FromMilliseconds(250);
    public TimeSpan Max { get; init; } = TimeSpan.FromSeconds(30);
    public double Multiplier { get; init; } = 2;
    public bool Jitter { get; init; } = true;
}

public sealed record QueueConsumerStatus(
    string State, bool IsRunning, bool IsPaused, int InFlight, int Concurrency);

public sealed class QueueConsumer : IAsyncDisposable
{
    private readonly ScopedQueueClient _queue;
    private readonly QueueConsumerOptions _options;
    private readonly CancellationTokenSource _abort = new();
    private readonly SemaphoreSlim _pauseGate = new(1, 1);
    private volatile bool _stopping;
    private volatile bool _paused;
    private volatile string _state = "idle";
    private int _inFlight;
    private Task? _run;

    internal QueueConsumer(ScopedQueueClient queue, QueueConsumerOptions options)
    {
        Sql.AssertIdentifier(options.Consumer, "consumer name");
        if (!string.IsNullOrEmpty(options.Group))
            Sql.AssertIdentifier(options.Group!, "group name");
        if (options.Wait <= TimeSpan.Zero)
            throw new HelperException.InvalidArgument("queue consumer wait must be positive");
        if (options.Concurrency is < 1 or > 128)
            throw new HelperException.InvalidArgument(
                "queue consumer concurrency must be between 1 and 128");
        if (options.ReceiveBackoff.Initial <= TimeSpan.Zero ||
            options.ReceiveBackoff.Max < options.ReceiveBackoff.Initial ||
            options.ReceiveBackoff.Multiplier < 1)
            throw new HelperException.InvalidArgument("invalid queue receive backoff");
        if (options.LeaseHeartbeat < TimeSpan.Zero || options.HandlerTimeout < TimeSpan.Zero)
            throw new HelperException.InvalidArgument(
                "queue consumer heartbeat and timeout must be non-negative");
        _queue = queue;
        _options = options;
    }

    public Task StartAsync(CancellationToken ct = default)
    {
        if (_run is not null)
            throw new HelperException.InvalidArgument("queue consumer already started");
        _state = "running";
        _run = RunAsync(ct);
        return Task.CompletedTask;
    }

    public async Task StopAsync()
    {
        RequestStop();
        if (_run is not null) await _run.ConfigureAwait(false);
    }

    public void RequestStop()
    {
        _stopping = true;
        _state = "stopping";
        Resume();
    }

    public void Pause()
    {
        if (_state != "running") return;
        _pauseGate.Wait();
        _paused = true;
        _state = "paused";
    }

    public void Resume()
    {
        if (!_paused) return;
        _paused = false;
        if (_state == "paused") _state = "running";
        _pauseGate.Release();
    }

    public void Abort()
    {
        _stopping = true;
        _state = "stopping";
        Resume();
        _abort.Cancel();
    }

    public Task Completion => _run ?? Task.CompletedTask;

    public QueueConsumerStatus Status => new(
        _state,
        _state is "running" or "paused",
        _paused,
        Volatile.Read(ref _inFlight),
        _options.Concurrency);

    private async Task RunAsync(CancellationToken external)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(external, _abort.Token);
        var ct = linked.Token;
        try
        {
            async Task RunLaneAndCancelOnFailure()
            {
                try { await RunLaneAsync(ct).ConfigureAwait(false); }
                catch
                {
                    linked.Cancel();
                    throw;
                }
            }
            var lanes = Enumerable.Range(0, _options.Concurrency)
                .Select(_ => RunLaneAndCancelOnFailure());
            await Task.WhenAll(lanes).ConfigureAwait(false);
            _state = "stopped";
        }
        catch
        {
            _state = "failed";
            linked.Cancel();
            throw;
        }
    }

    private async Task RunLaneAsync(CancellationToken ct)
    {
        var readOptions = new QueueClient.ReadWaitOptions { Group = _options.Group, Count = 1 };
        var receiveFailures = 0;
        while (!_stopping && !ct.IsCancellationRequested)
        {
            await _pauseGate.WaitAsync(ct).ConfigureAwait(false);
            _pauseGate.Release();
            if (_stopping) return;
            IReadOnlyList<QueueMessage> messages;
            try
            {
                messages = await _queue.ReadWaitAsync(
                    _options.Consumer, _options.Wait, readOptions, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception error)
            {
                if (_options.OnError is null) throw;
                await _options.OnError(error, null, ct).ConfigureAwait(false);
                receiveFailures++;
                await ReceiveBackoffAsync(receiveFailures, ct).ConfigureAwait(false);
                continue;
            }
            receiveFailures = 0;
            if (messages.Count == 0) continue;
            await ProcessMessageAsync(messages[0], ct).ConfigureAwait(false);
        }
    }

    private async Task ProcessMessageAsync(QueueMessage message, CancellationToken workerToken)
    {
        if (string.IsNullOrEmpty(message.DeliveryId))
        {
            var error = new HelperException.InvalidResponse(
                "queue delivery is missing delivery_id");
            if (_options.OnError is null) throw error;
            await _options.OnError(error, message, workerToken).ConfigureAwait(false);
            return;
        }
        Interlocked.Increment(ref _inFlight);
        using var handlerAbort = CancellationTokenSource.CreateLinkedTokenSource(workerToken);
        using var heartbeatDone = new CancellationTokenSource();
        try
        {
            var handler = _options.Handler(message, handlerAbort.Token).AsTask();
            var heartbeat = _options.LeaseHeartbeat is { } interval && interval > TimeSpan.Zero
                ? HeartbeatAsync(message.DeliveryId, interval, heartbeatDone.Token, workerToken)
                : Task.Delay(Timeout.InfiniteTimeSpan, heartbeatDone.Token);
            var timeout = _options.HandlerTimeout is { } duration && duration > TimeSpan.Zero
                ? Task.Delay(duration, workerToken)
                : Task.Delay(Timeout.InfiniteTimeSpan, workerToken);
            var completed = await Task.WhenAny(handler, heartbeat, timeout).ConfigureAwait(false);
            if (workerToken.IsCancellationRequested)
            {
                handlerAbort.Cancel();
                try { await handler.ConfigureAwait(false); }
                catch { }
                return;
            }
            if (completed == heartbeat)
            {
                Exception leaseError;
                try
                {
                    await heartbeat.ConfigureAwait(false);
                    return;
                }
                catch (Exception error)
                {
                    leaseError = error;
                }
                handlerAbort.Cancel();
                try { await handler.ConfigureAwait(false); } catch { }
                if (_options.OnError is null) throw leaseError;
                await _options.OnError(leaseError, message, workerToken).ConfigureAwait(false);
                return;
            }
            if (completed == timeout)
            {
                handlerAbort.Cancel();
                try { await handler.ConfigureAwait(false); } catch { }
                var error = new HelperException.QueueHandlerTimeout(
                    $"queue handler exceeded {_options.HandlerTimeout}");
                await _queue.NackAsync(message.DeliveryId, _options.RetryDelay, workerToken)
                    .ConfigureAwait(false);
                if (_options.OnError is null) throw error;
                await _options.OnError(error, message, workerToken).ConfigureAwait(false);
                return;
            }

            heartbeatDone.Cancel();
            try { await heartbeat.ConfigureAwait(false); }
            catch (OperationCanceledException) when (heartbeatDone.IsCancellationRequested) { }
            catch (Exception leaseError)
            {
                if (_options.OnError is null) throw;
                await _options.OnError(leaseError, message, workerToken).ConfigureAwait(false);
                return;
            }
            try
            {
                await handler.ConfigureAwait(false);
            }
            catch (Exception error)
            {
                await _queue.NackAsync(message.DeliveryId, _options.RetryDelay, workerToken)
                    .ConfigureAwait(false);
                if (_options.OnError is null) throw;
                await _options.OnError(error, message, workerToken).ConfigureAwait(false);
                return;
            }
            try
            {
                await _queue.AckAsync(message.DeliveryId, workerToken).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                if (_options.OnError is null) throw;
                await _options.OnError(error, message, workerToken).ConfigureAwait(false);
            }
        }
        finally
        {
            heartbeatDone.Cancel();
            Interlocked.Decrement(ref _inFlight);
        }
    }

    private async Task HeartbeatAsync(
        string deliveryId,
        TimeSpan interval,
        CancellationToken done,
        CancellationToken workerToken)
    {
        while (true)
        {
            await Task.Delay(interval, done).ConfigureAwait(false);
            await _queue.ExtendAsync(deliveryId, workerToken).ConfigureAwait(false);
        }
    }

    private async Task ReceiveBackoffAsync(int failures, CancellationToken ct)
    {
        var options = _options.ReceiveBackoff;
        var milliseconds = Math.Min(
            options.Max.TotalMilliseconds,
            options.Initial.TotalMilliseconds * Math.Pow(options.Multiplier, failures - 1));
        if (options.Jitter) milliseconds *= Random.Shared.NextDouble();
        if (milliseconds > 0)
            await Task.Delay(TimeSpan.FromMilliseconds(milliseconds), ct).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        Abort();
        if (_run is not null)
        {
            try { await _run.ConfigureAwait(false); }
            catch (OperationCanceledException) { }
        }
        _abort.Dispose();
    }
}

/// <summary>
/// Transaction namespace (SDK Helper Spec §7). Imperative
/// <see cref="BeginAsync"/> / <see cref="CommitAsync"/> /
/// <see cref="RollbackAsync"/> plus an optional callback form
/// <see cref="RunAsync"/>. Nested <see cref="RunAsync"/> rejects with
/// INVALID_ARGUMENT — callers needing savepoints should issue them
/// directly via <c>conn.QueryAsync</c>.
/// </summary>
public sealed class TxClient
{
    private readonly IQuerier _q;
    private bool _inRun;

    internal TxClient(IQuerier q) { _q = q; }

    public async ValueTask BeginAsync(CancellationToken ct = default)
        => await _q.QueryAsync("BEGIN", Array.Empty<object?>(), ct).ConfigureAwait(false);

    public async ValueTask CommitAsync(CancellationToken ct = default)
        => await _q.QueryAsync("COMMIT", Array.Empty<object?>(), ct).ConfigureAwait(false);

    public async ValueTask RollbackAsync(CancellationToken ct = default)
        => await _q.QueryAsync("ROLLBACK", Array.Empty<object?>(), ct).ConfigureAwait(false);

    /// <summary>
    /// Callback form: opens a transaction, runs <paramref name="body"/>,
    /// commits on success, rolls back and re-throws on failure. Nested
    /// invocation rejects with INVALID_ARGUMENT (spec §7.2).
    /// </summary>
    public async ValueTask RunAsync(Func<TxClient, ValueTask> body, CancellationToken ct = default)
    {
        if (body is null)
            throw new HelperException.InvalidArgument("tx.run requires a callback");
        if (_inRun)
            throw new HelperException.InvalidArgument(
                "tx.run does not support nesting; use raw SAVEPOINT via conn.QueryAsync");
        _inRun = true;
        try
        {
            await BeginAsync(ct).ConfigureAwait(false);
            try
            {
                await body(this).ConfigureAwait(false);
            }
            catch
            {
                try { await RollbackAsync(ct).ConfigureAwait(false); }
                catch { /* preserve original exception */ }
                throw;
            }
            await CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _inRun = false;
        }
    }
}

internal static class Sql
{
    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    public static string KvPath(string collection, string key)
    {
        foreach (char ch in collection)
        {
            if (!IsIdentChar(ch))
                throw new HelperException.InvalidArgument(
                    $"invalid KV collection \"{collection}\": character \"{ch}\" is not supported");
        }
        return collection + "." + KvKeySegment(key);
    }

    public static string KvKeySegment(string value)
        => !string.IsNullOrEmpty(value) && AllIdentChars(value)
            ? value
            : "'" + value.Replace("\\", "\\\\").Replace("'", "''") + "'";

    public static string KvValueLiteral(object? value)
    {
        return value switch
        {
            null => "NULL",
            bool b => b ? "true" : "false",
            string s => "'" + s.Replace("\\", "\\\\").Replace("'", "''") + "'",
            sbyte or byte or short or ushort or int or uint or long or ulong => value.ToString()!,
            float f => f.ToString(System.Globalization.CultureInfo.InvariantCulture),
            double d => d.ToString(System.Globalization.CultureInfo.InvariantCulture),
            decimal m => m.ToString(System.Globalization.CultureInfo.InvariantCulture),
            _ => "'" + JsonSerializer.Serialize(value, JsonOpts).Replace("\\", "\\\\").Replace("'", "''") + "'",
        };
    }

    public static string KvTagLiteral(string tag) => "'" + tag.Replace("\\", "\\\\").Replace("'", "''") + "'";

    public static string QueueValueLiteral(object? value)
    {
        return value switch
        {
            null => "NULL",
            bool b => b ? "true" : "false",
            string s => "'" + s.Replace("\\", "\\\\").Replace("'", "''") + "'",
            sbyte or byte or short or ushort or int or uint or long or ulong => value.ToString()!,
            float f => f.ToString(System.Globalization.CultureInfo.InvariantCulture),
            double d => d.ToString(System.Globalization.CultureInfo.InvariantCulture),
            decimal m => m.ToString(System.Globalization.CultureInfo.InvariantCulture),
            _ => JsonSerializer.Serialize(value, JsonOpts),
        };
    }

    public static string ValueLiteral(object? value) => KvValueLiteral(value);

    /// <summary>
    /// Returns the raw JSON encoding of <paramref name="value"/> with no
    /// surrounding quotes and no SQL escaping, for use where the RQL lexer
    /// parses an inline JSON literal directly (e.g. <c>DOCUMENT VALUES (...)</c>).
    /// </summary>
    public static string JsonInlineLiteral(object? value)
        => JsonSerializer.Serialize(value, JsonOpts);

    public static string Identifier(string value)
        => !string.IsNullOrEmpty(value) && AllIdentChars(value)
            ? value
            : "\"" + value.Replace("\"", "\"\"") + "\"";

    public static string IdentifierPath(string value)
        => !value.Contains('.') ? Identifier(value)
            : string.Join('.', value.Split('.').Select(Identifier));

    public static void AssertIdentifier(string value, string label)
    {
        if (string.IsNullOrEmpty(value) || !AllIdentChars(value))
            throw new HelperException.InvalidArgument(
                $"invalid {label} \"{value}\": must match [A-Za-z0-9_]+");
    }

    public static int NormalizeLimit(int value)
    {
        if (value == 0) return 100;
        if (value < 0) throw new HelperException.InvalidArgument("limit must be a positive integer");
        return value;
    }

    public static bool IsIdentChar(char c)
        => (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
            || (c >= '0' && c <= '9') || c == '_';

    public static bool AllIdentChars(string s)
    {
        foreach (char c in s) if (!IsIdentChar(c)) return false;
        return true;
    }

    // --- response parsing ----------------------------------------------

    public static Dictionary<string, object?>? DecodeBody(ReadOnlySpan<byte> body)
    {
        if (body.IsEmpty) return null;
        try
        {
            using var doc = JsonDocument.Parse(body.ToArray());
            if (doc.RootElement.ValueKind != JsonValueKind.Object) return null;
            return JsonElementToDict(doc.RootElement);
        }
        catch
        {
            return null;
        }
    }

    private static Dictionary<string, object?> JsonElementToDict(JsonElement el)
    {
        var dict = new Dictionary<string, object?>();
        foreach (var prop in el.EnumerateObject())
            dict[prop.Name] = JsonElementToObject(prop.Value);
        return dict;
    }

    private static object? JsonElementToObject(JsonElement el) => el.ValueKind switch
    {
        JsonValueKind.Null => null,
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.String => el.GetString(),
        JsonValueKind.Number => el.TryGetInt64(out long l) ? l : el.GetDouble(),
        JsonValueKind.Array => el.EnumerateArray().Select(JsonElementToObject).ToList(),
        JsonValueKind.Object => JsonElementToDict(el),
        _ => null,
    };

    public static long AffectedFromMap(IReadOnlyDictionary<string, object?> obj)
    {
        if (!obj.TryGetValue("affected", out var v) || v is null) return 0L;
        return v switch
        {
            long l => l,
            int i => i,
            double d => (long)d,
            float f => (long)f,
            decimal m => (long)m,
            _ => 0L,
        };
    }

    public static (IReadOnlyDictionary<string, object?>? row, long affected) FirstRow(ReadOnlySpan<byte> body)
    {
        var obj = DecodeBody(body);
        if (obj is null) return (null, 0L);
        long affected = AffectedFromMap(obj);
        List<object?>? rows = obj.TryGetValue("rows", out var raw) ? raw as List<object?> : null;
        if (rows is null || rows.Count == 0)
        {
            if (obj.TryGetValue("result", out var nested) && nested is Dictionary<string, object?> nm)
            {
                rows = nm.TryGetValue("rows", out var nr) ? nr as List<object?> : null;
                if (affected == 0L) affected = AffectedFromMap(nm);
            }
        }
        if (rows is null || rows.Count == 0) return (null, affected);
        if (rows[0] is Dictionary<string, object?> first) return (RowValues(first), affected);
        return (null, affected);
    }

    public static IReadOnlyList<IReadOnlyDictionary<string, object?>> AllRows(ReadOnlySpan<byte> body)
    {
        var obj = DecodeBody(body);
        if (obj is null) return Array.Empty<IReadOnlyDictionary<string, object?>>();
        List<object?>? raw = obj.TryGetValue("rows", out var r) ? r as List<object?> : null;
        if (raw is null)
        {
            if (obj.TryGetValue("result", out var nested) && nested is Dictionary<string, object?> nm)
                raw = nm.TryGetValue("rows", out var nr) ? nr as List<object?> : null;
        }
        if (raw is null) return Array.Empty<IReadOnlyDictionary<string, object?>>();
        var rows = new List<IReadOnlyDictionary<string, object?>>(raw.Count);
        foreach (var item in raw)
            if (item is Dictionary<string, object?> m) rows.Add(RowValues(m));
        return rows;
    }

    private static Dictionary<string, object?> RowValues(Dictionary<string, object?> row)
        => row.ToDictionary(field => field.Key, field => ColumnValue(field.Value));

    /// <summary>
    /// The server writes a number that JSON can't hold as an object of one text.
    /// It does so only when it has to, and never inside a document, so
    /// <c>{"$int":"5"}</c> is a document of the user. A decimal with more digits
    /// than <see cref="decimal"/> holds comes as text.
    /// </summary>
    private static object? ColumnValue(object? value)
    {
        const long maxJsonInteger = 9_007_199_254_740_991;
        const System.Globalization.NumberStyles digits =
            System.Globalization.NumberStyles.AllowLeadingSign
            | System.Globalization.NumberStyles.AllowDecimalPoint;
        var culture = System.Globalization.CultureInfo.InvariantCulture;
        if (value is List<object?> items) return items.Select(ColumnValue).ToList();
        if (value is not Dictionary<string, object?> { Count: 1 } form) return value;
        var (name, content) = form.First();
        if (content is not string text) return value;
        switch (name)
        {
            case "$int" when long.TryParse(text, digits, culture, out long signed)
                && signed is > maxJsonInteger or < -maxJsonInteger:
                return signed;
            case "$uint" when ulong.TryParse(text, digits, culture, out ulong unsigned)
                && unsigned > (ulong)maxJsonInteger:
                return unsigned <= long.MaxValue ? (object)(long)unsigned : unsigned;
            case "$decimal" when IsJsonNumber(text):
                return decimal.TryParse(text, digits, culture, out decimal exact)
                    && exact.ToString(culture) == text ? (object)exact : text;
            case "$float" when text is "NaN" or "Infinity" or "-Infinity":
                return double.Parse(text, culture);
            default:
                return value;
        }
    }

    private static bool IsJsonNumber(string text)
    {
        try
        {
            using var number = JsonDocument.Parse(text);
            return number.RootElement.ValueKind == JsonValueKind.Number;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    public static long AffectedFromBody(ReadOnlySpan<byte> body)
    {
        var obj = DecodeBody(body);
        if (obj is null) return 0L;
        long direct = AffectedFromMap(obj);
        if (direct > 0L) return direct;
        if (obj.TryGetValue("result", out var nested) && nested is Dictionary<string, object?> nm)
            return AffectedFromMap(nm);
        return 0L;
    }

    public static string? RidString(object? value) => value switch
    {
        null => null,
        string s => s,
        long l => l.ToString(System.Globalization.CultureInfo.InvariantCulture),
        ulong u => u.ToString(System.Globalization.CultureInfo.InvariantCulture),
        int i => i.ToString(System.Globalization.CultureInfo.InvariantCulture),
        double d => d.ToString(System.Globalization.CultureInfo.InvariantCulture),
        _ => null,
    };
}
