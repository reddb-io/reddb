using System;
namespace Reddb;
public sealed class ConnectOptions
{
    public static readonly ConnectOptions Defaults = new();
    public string? Username { get; init; }
    public string? Password { get; init; }
    public string? Token { get; init; }
    public string? ApiKey { get; init; }
    public string? ClientName { get; init; }
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeSpan? ConnectTimeout { get; init; }
}
