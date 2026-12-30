using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
namespace Reddb;
public interface IConn : IAsyncDisposable
{
    ValueTask<ReadOnlyMemory<byte>> QueryWithOptionsAsync(string sql, ReadOptions options, params object?[] args)
        => ValueTask.FromException<ReadOnlyMemory<byte>>(new NotSupportedException("CONSISTENCY_UNSUPPORTED"));
    ValueTask<ReadOnlyMemory<byte>> QueryAsync(string sql, CancellationToken cancellationToken = default);
    ValueTask<ReadOnlyMemory<byte>> QueryAsync(string sql, params object?[] args);
    async ValueTask<T?> QueryAsync<T>(string sql, params object?[] args)
    {
        ReadOnlyMemory<byte> rows = await QueryAsync(sql, args).ConfigureAwait(false);
        return JsonSerializer.Deserialize<T>(rows.Span);
    }
    ValueTask InsertAsync(string collection, object payload, CancellationToken cancellationToken = default);
    ValueTask BulkInsertAsync(string collection, IReadOnlyList<object> rows, CancellationToken cancellationToken = default);
    ValueTask<ReadOnlyMemory<byte>> GetAsync(string collection, string id, CancellationToken cancellationToken = default);
    ValueTask DeleteAsync(string collection, string id, CancellationToken cancellationToken = default);
    ValueTask PingAsync(CancellationToken cancellationToken = default);
}
