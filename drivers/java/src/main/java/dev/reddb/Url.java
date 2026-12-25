package dev.reddb;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.net.URLDecoder;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Connection-string parser for the Java driver. Mirrors
 * `drivers/js/src/url.js` semantics: one URL covers every transport.
 *
 * Supported shapes:
 * <pre>
 *   red://[user[:pass]@]host[:port][?...]      plain RedWire (TCP)
 *   reds://[user[:pass]@]host[:port][?...]     RedWire over TLS
 *   http://host[:port]/                        HTTP (REST)
 *   https://host[:port]/                       HTTPS
 *   file:///abs/path/file.rdb  red:///abs/path  embedded single-file
 *   memory://  red://memory                    embedded in-memory
 * </pre>
 *
 * Default ports follow the RedDB listener contract: RedWire 5050,
 * HTTP 5000, HTTPS 55555.
 */
public final class Url {
    /** Default RedWire port. */
    public static final int DEFAULT_PORT = 5050;

    public enum Kind { REDWIRE, REDWIRE_TLS, HTTP, HTTPS, EMBEDDED_FILE, EMBEDDED_MEMORY }

    private final String original;
    private final Kind kind;
    private final String host;
    private final int port;
    private final String path;
    private final String username;
    private final String password;
    private final String token;
    private final String apiKey;
    private final Map<String, String> params;

    private Url(Builder b) {
        this.original = b.original;
        this.kind = b.kind;
        this.host = b.host;
        this.port = b.port;
        this.path = b.path;
        this.username = b.username;
        this.password = b.password;
        this.token = b.token;
        this.apiKey = b.apiKey;
        this.params = b.params == null ? Collections.emptyMap() : Collections.unmodifiableMap(b.params);
    }

    public String original() { return original; }
    public Kind kind() { return kind; }
    public String host() { return host; }
    public int port() { return port; }
    public String path() { return path; }
    public String username() { return username; }
    public String password() { return password; }
    public String token() { return token; }
    public String apiKey() { return apiKey; }
    public Map<String, String> params() { return params; }

    /** True for `red://` and `reds://` (the binary protocol). */
    public boolean isRedwire() { return kind == Kind.REDWIRE || kind == Kind.REDWIRE_TLS; }

    /** True for `reds://` or `https://`. */
    public boolean isTls() { return kind == Kind.REDWIRE_TLS || kind == Kind.HTTPS; }

    /** True for either embedded variant. */
    public boolean isEmbedded() { return kind == Kind.EMBEDDED_FILE || kind == Kind.EMBEDDED_MEMORY; }

    /**
     * Parse any supported URI string.
     * @throws IllegalArgumentException for unsupported schemes / malformed inputs
     */
    public static Url parse(String uri) {
        if (uri == null || uri.isEmpty()) {
            throw new IllegalArgumentException(
                "connect requires a URI string (e.g. 'red://localhost:5050')");
        }
        // Embedded shortcuts — canonical memory:// / file:// plus red:// aliases.
        if (uri.equals("memory:") || uri.equals("memory://")
            || uri.equals("red:") || uri.equals("red:/") || uri.equals("red://")
            || uri.equals("red://memory") || uri.equals("red://memory/")
            || uri.equals("red://:memory") || uri.equals("red://:memory:")) {
            return new Builder().original(uri).kind(Kind.EMBEDDED_MEMORY).build();
        }
        if (uri.equals("tmp:") || uri.equals("tmp://")) {
            return new Builder().original(uri).kind(Kind.EMBEDDED_FILE).path("tmp://").build();
        }
        if (uri.startsWith("red:///")) {
            String p = uri.substring("red://".length()); // keeps leading '/'
            return new Builder().original(uri).kind(Kind.EMBEDDED_FILE).path(p).build();
        }
        if (uri.toLowerCase(Locale.ROOT).startsWith("file://")) {
            URI parsed = parseAsJavaUri(uri);
            if (parsed.getHost() != null && !parsed.getHost().isEmpty()
                && !parsed.getHost().equals("localhost")) {
                throw new IllegalArgumentException("embedded file URI must not name a remote host");
            }
            if (parsed.getPath() == null || parsed.getPath().isEmpty()) {
                throw new IllegalArgumentException("embedded file URI is missing a path");
            }
            return new Builder().original(uri).kind(Kind.EMBEDDED_FILE)
                .path(parsed.getPath()).build();
        }

        String scheme = schemeOf(uri);
        Kind kind = kindFromScheme(scheme);
        if (kind == null) {
            throw new IllegalArgumentException(
                "unsupported URI scheme: '" + scheme + "' in '" + uri + "'."
                    + " Supported: red, reds, http, https");
        }

        URI parsed = parseAsJavaUri(uri);
        String host = parsed.getHost();
        if (host == null || host.isEmpty()) {
            throw new IllegalArgumentException(
                "URI is missing a host: '" + uri + "'");
        }
        Map<String, String> params = parseQuery(parsed.getRawQuery());
        kind = kindFromParams(kind, params);
        int port = parsed.getPort();
        if (port < 0) port = defaultPortFor(kind);

        String userInfo = parsed.getRawUserInfo();
        String username = null;
        String password = null;
        if (userInfo != null && !userInfo.isEmpty()) {
            int colon = userInfo.indexOf(':');
            if (colon >= 0) {
                username = decode(userInfo.substring(0, colon));
                password = decode(userInfo.substring(colon + 1));
            } else {
                username = decode(userInfo);
            }
        }

        String token = params.get("token");
        String apiKey = params.containsKey("apiKey") ? params.get("apiKey") : params.get("api_key");

        String path = parsed.getRawPath();
        if (path != null && (path.isEmpty() || path.equals("/"))) path = null;

        return new Builder()
            .original(uri).kind(kind)
            .host(host).port(port).path(path)
            .username(username).password(password)
            .token(token).apiKey(apiKey)
            .params(params)
            .build();
    }

    private static String schemeOf(String uri) {
        int colon = uri.indexOf(':');
        if (colon <= 0) {
            throw new IllegalArgumentException("URI missing scheme: '" + uri + "'");
        }
        return uri.substring(0, colon).toLowerCase(Locale.ROOT);
    }

    private static Kind kindFromScheme(String scheme) {
        switch (scheme) {
            case "red": return Kind.REDWIRE;
            case "reds": return Kind.REDWIRE_TLS;
            case "http": return Kind.HTTP;
            case "https": return Kind.HTTPS;
            default: return null;
        }
    }

    /**
     * An address that asks for TLS gets it or is an error. {@code proto=} picks the transport
     * of {@code red://}. A TLS transport there, {@code tls=true|1} and every {@code sslmode=}
     * except {@code disable} mean the same as the TLS scheme. TLS always checks the certificate
     * and the host name. {@code ca}, {@code cert} and {@code key} need TLS.
     */
    private static Kind kindFromParams(Kind kind, Map<String, String> params) {
        Kind proto = kindFromProto(params.getOrDefault("proto", "").toLowerCase(Locale.ROOT));
        if (kind == Kind.REDWIRE) kind = proto;
        boolean secure = proto == Kind.REDWIRE_TLS || proto == Kind.HTTPS;
        String tls = params.getOrDefault("tls", "false").toLowerCase(Locale.ROOT);
        switch (tls) {
            case "true": case "1": secure = true; break;
            case "false": case "0": break;
            default: throw new IllegalArgumentException("tls='" + tls + "' must be true or false");
        }
        String sslmode = params.getOrDefault("sslmode", "").toLowerCase(Locale.ROOT);
        switch (sslmode) {
            case "require": case "verify-ca": case "verify-full": secure = true; break;
            case "": case "disable": break;
            default: throw new IllegalArgumentException("unknown sslmode='" + sslmode + "'");
        }
        if (kind != Kind.REDWIRE && kind != Kind.HTTP) return kind;
        if (secure) return kind == Kind.HTTP ? Kind.HTTPS : Kind.REDWIRE_TLS;
        for (String name : new String[] {"ca", "cert", "key"}) {
            if (params.containsKey(name)) {
                throw new IllegalArgumentException(
                    name + " needs TLS: use reds:// or https://, or tls=true");
            }
        }
        return kind;
    }

    private static Kind kindFromProto(String proto) {
        switch (proto) {
            case "": case "redwire": case "grpc": return Kind.REDWIRE;
            case "redwires": case "grpcs": return Kind.REDWIRE_TLS;
            default:
                Kind kind = kindFromScheme(proto);
                if (kind == null) {
                    throw new IllegalArgumentException("unknown proto='" + proto + "'."
                        + " Supported: red, reds, http, https, grpc, grpcs");
                }
                return kind;
        }
    }

    private static int defaultPortFor(Kind kind) {
        switch (kind) {
            case HTTP: return 5000;
            case HTTPS: return 55555;
            default: return DEFAULT_PORT;
        }
    }

    private static URI parseAsJavaUri(String uri) {
        // java.net.URI is happy with red:// and reds:// (any scheme is fine).
        try {
            return new URI(uri);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("failed to parse URI '" + uri + "': " + e.getMessage(), e);
        }
    }

    private static Map<String, String> parseQuery(String raw) {
        Map<String, String> out = new LinkedHashMap<>();
        if (raw == null || raw.isEmpty()) return out;
        for (String pair : raw.split("&")) {
            if (pair.isEmpty()) continue;
            int eq = pair.indexOf('=');
            String k = eq < 0 ? pair : pair.substring(0, eq);
            String v = eq < 0 ? "" : pair.substring(eq + 1);
            out.put(decode(k), decode(v));
        }
        return out;
    }

    private static String decode(String s) {
        return URLDecoder.decode(s, StandardCharsets.UTF_8);
    }

    /** Internal builder — keeps the public type immutable. */
    static final class Builder {
        String original;
        Kind kind;
        String host;
        int port = DEFAULT_PORT;
        String path;
        String username;
        String password;
        String token;
        String apiKey;
        Map<String, String> params;

        Builder original(String v) { this.original = v; return this; }
        Builder kind(Kind v) { this.kind = v; return this; }
        Builder host(String v) { this.host = v; return this; }
        Builder port(int v) { this.port = v; return this; }
        Builder path(String v) { this.path = v; return this; }
        Builder username(String v) { this.username = v; return this; }
        Builder password(String v) { this.password = v; return this; }
        Builder token(String v) { this.token = v; return this; }
        Builder apiKey(String v) { this.apiKey = v; return this; }
        Builder params(Map<String, String> v) { this.params = v; return this; }
        Url build() { return new Url(this); }
    }
}
