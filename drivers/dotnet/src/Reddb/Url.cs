using System;
using System.Collections.Generic;
using System.Globalization;
using System.Net;
namespace Reddb;
public sealed class RedUrl
{
    public const int DefaultPort = 5050;
    public enum Kind { Redwire, RedwireTls, Http, Https, EmbeddedFile, EmbeddedMemory }
    public string Original { get; }
    public Kind Scheme { get; }
    public string? Host { get; }
    public int Port { get; }
    public string? Path { get; }
    public string? Username { get; }
    public string? Password { get; }
    public string? Token { get; }
    public string? ApiKey { get; }
    public IReadOnlyDictionary<string, string> Params { get; }
    public bool IsRedwire => Scheme is Kind.Redwire or Kind.RedwireTls;
    public bool IsTls => Scheme is Kind.RedwireTls or Kind.Https;
    public bool IsEmbedded => Scheme is Kind.EmbeddedFile or Kind.EmbeddedMemory;
    private RedUrl(
        string original,
        Kind scheme,
        string? host,
        int port,
        string? path,
        string? username,
        string? password,
        string? token,
        string? apiKey,
        IReadOnlyDictionary<string, string> queryParams)
    {
        Original = original;
        Scheme = scheme;
        Host = host;
        Port = port;
        Path = path;
        Username = username;
        Password = password;
        Token = token;
        ApiKey = apiKey;
        Params = queryParams;
    }
    public static RedUrl Parse(string uri)
    {
        if (string.IsNullOrEmpty(uri))
        {
            throw new ArgumentException(
                "connect requires a URI string (e.g. 'red://localhost:5050')",
                nameof(uri));
        }
        if (uri == "memory:" || uri == "memory://"
            || uri == "red:" || uri == "red:/" || uri == "red://"
            || uri == "red://memory" || uri == "red://memory/"
            || uri == "red://:memory" || uri == "red://:memory:")
        {
            return new RedUrl(
                uri,
                Kind.EmbeddedMemory,
                host: null,
                port: DefaultPort,
                path: null,
                username: null,
                password: null,
                token: null,
                apiKey: null,
                queryParams: EmptyParams);
        }
        if (uri == "tmp:" || uri == "tmp://")
        {
            return new RedUrl(
                uri, Kind.EmbeddedFile, host: null, port: DefaultPort, path: "tmp://",
                username: null, password: null, token: null, apiKey: null, queryParams: EmptyParams);
        }
        if (uri.StartsWith("file://", StringComparison.OrdinalIgnoreCase))
        {
            Uri file;
            try
            {
                file = new Uri(uri, UriKind.Absolute);
            }
            catch (UriFormatException ex)
            {
                throw new ArgumentException($"failed to parse embedded file URI '{uri}'", nameof(uri), ex);
            }
            if (!file.IsFile || string.IsNullOrEmpty(file.LocalPath))
            {
                throw new ArgumentException($"embedded file URI is missing a path: '{uri}'", nameof(uri));
            }
            return new RedUrl(
                uri,
                Kind.EmbeddedFile,
                host: null,
                port: DefaultPort,
                path: file.LocalPath,
                username: null,
                password: null,
                token: null,
                apiKey: null,
                queryParams: EmptyParams);
        }
        if (uri.StartsWith("red:///", StringComparison.Ordinal))
        {
            string p = uri.Substring("red://".Length);
            return new RedUrl(
                uri,
                Kind.EmbeddedFile,
                host: null,
                port: DefaultPort,
                path: p,
                username: null,
                password: null,
                token: null,
                apiKey: null,
                queryParams: EmptyParams);
        }
        string scheme = SchemeOf(uri);
        Kind kind = KindFromScheme(scheme)
            ?? throw new ArgumentException(
                $"unsupported URI scheme: '{scheme}' in '{uri}'. Supported: red, reds, http, https",
                nameof(uri));
        string parseable = uri;
        if (scheme == "red") parseable = "rwire" + uri.Substring(3);
        else if (scheme == "reds") parseable = "rwires" + uri.Substring(4);
        Uri parsed;
        try
        {
            parsed = new Uri(parseable, UriKind.Absolute);
        }
        catch (UriFormatException ex)
        {
            throw new ArgumentException(
                $"failed to parse URI '{uri}': {ex.Message}",
                nameof(uri),
                ex);
        }
        string host = parsed.Host;
        if (string.IsNullOrEmpty(host))
        {
            throw new ArgumentException(
                $"URI is missing a host: '{uri}'",
                nameof(uri));
        }
        var queryParams = ParseQuery(parsed.Query);
        kind = KindFromParams(kind, queryParams);
        int port = HasExplicitPort(uri, host) ? parsed.Port : DefaultPortFor(kind);
        string? username = null;
        string? password = null;
        string userInfo = parsed.UserInfo ?? string.Empty;
        if (userInfo.Length > 0)
        {
            int colon = userInfo.IndexOf(':');
            if (colon >= 0)
            {
                username = WebUtility.UrlDecode(userInfo.Substring(0, colon));
                password = WebUtility.UrlDecode(userInfo.Substring(colon + 1));
            }
            else
            {
                username = WebUtility.UrlDecode(userInfo);
            }
        }
        queryParams.TryGetValue("token", out string? token);
        string? apiKey = null;
        if (queryParams.TryGetValue("apiKey", out string? a)) apiKey = a;
        else if (queryParams.TryGetValue("api_key", out string? b)) apiKey = b;
        string? path = parsed.AbsolutePath;
        if (string.IsNullOrEmpty(path) || path == "/") path = null;
        return new RedUrl(
            uri,
            kind,
            host,
            port,
            path,
            username,
            password,
            token,
            apiKey,
            queryParams);
    }
    private static readonly IReadOnlyDictionary<string, string> EmptyParams =
        new Dictionary<string, string>(0);
    private static int DefaultPortFor(Kind kind) => kind switch
    {
        Kind.Http => 5000,
        Kind.Https => 55555,
        _ => DefaultPort,
    };
    private static bool HasExplicitPort(string uri, string host)
    {
        int idx = uri.IndexOf("://", StringComparison.Ordinal);
        if (idx < 0) return false;
        int start = idx + 3;
        int end = uri.Length;
        for (int i = start; i < uri.Length; i++)
        {
            char c = uri[i];
            if (c == '/' || c == '?' || c == '#') { end = i; break; }
        }
        string authority = uri.Substring(start, end - start);
        int at = authority.LastIndexOf('@');
        if (at >= 0) authority = authority.Substring(at + 1);
        if (authority.StartsWith('['))
        {
            int rb = authority.IndexOf(']');
            if (rb < 0) return false;
            int portColon = authority.IndexOf(':', rb);
            return portColon > 0 && portColon < authority.Length - 1;
        }
        int lastColon = authority.LastIndexOf(':');
        return lastColon > 0 && lastColon < authority.Length - 1;
    }
    private static string SchemeOf(string uri)
    {
        int colon = uri.IndexOf(':');
        if (colon <= 0)
        {
            throw new ArgumentException(
                $"URI missing scheme: '{uri}'",
                nameof(uri));
        }
        return uri.Substring(0, colon).ToLower(CultureInfo.InvariantCulture);
    }
    private static Kind? KindFromScheme(string scheme) => scheme switch
    {
        "red" => Kind.Redwire,
        "reds" => Kind.RedwireTls,
        "http" => Kind.Http,
        "https" => Kind.Https,
        _ => null,
    };
    private static Kind KindFromParams(Kind kind, Dictionary<string, string> queryParams)
    {
        string name = queryParams.GetValueOrDefault("proto", string.Empty).ToLowerInvariant();
        Kind proto = name switch
        {
            "" or "redwire" or "grpc" => Kind.Redwire,
            "redwires" or "grpcs" => Kind.RedwireTls,
            _ => KindFromScheme(name)
                ?? throw new ArgumentException($"unknown proto='{name}'. Supported: red, reds, http, https, grpc, grpcs"),
        };
        string tlsValue = queryParams.GetValueOrDefault("tls", "false").ToLowerInvariant();
        bool tls = tlsValue switch
        {
            "true" or "1" => true,
            "false" or "0" => false,
            _ => throw new ArgumentException($"tls='{tlsValue}' must be true or false"),
        };
        string mode = queryParams.GetValueOrDefault("sslmode", string.Empty).ToLowerInvariant();
        bool sslmode = mode switch
        {
            "require" or "verify-ca" or "verify-full" => true,
            "" or "disable" => false,
            _ => throw new ArgumentException($"unknown sslmode='{mode}'"),
        };
        if (kind == Kind.Redwire) kind = proto;
        if (kind != Kind.Redwire && kind != Kind.Http) return kind;
        if (tls || sslmode || proto == Kind.RedwireTls || proto == Kind.Https)
        {
            return kind == Kind.Http ? Kind.Https : Kind.RedwireTls;
        }
        foreach (string file in new[] { "ca", "cert", "key" })
        {
            if (queryParams.ContainsKey(file))
            {
                throw new ArgumentException($"{file} needs TLS: use reds:// or https://, or tls=true");
            }
        }
        return kind;
    }
    private static Dictionary<string, string> ParseQuery(string raw)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        if (string.IsNullOrEmpty(raw)) return result;
        if (raw[0] == '?') raw = raw.Substring(1);
        if (raw.Length == 0) return result;
        foreach (string pair in raw.Split('&'))
        {
            if (pair.Length == 0) continue;
            int eq = pair.IndexOf('=');
            string k, v;
            if (eq < 0) { k = pair; v = string.Empty; }
            else { k = pair.Substring(0, eq); v = pair.Substring(eq + 1); }
            result[WebUtility.UrlDecode(k)] = WebUtility.UrlDecode(v);
        }
        return result;
    }
}
