#include "reddb/url.hpp"
#include "reddb/errors.hpp"

#include <algorithm>
#include <cctype>
#include <cstring>
#include <sstream>
#include <stdexcept>

namespace reddb {

namespace {

std::string to_lower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return s;
}

bool starts_with(const std::string& s, const char* prefix) {
    size_t n = std::strlen(prefix);
    return s.size() >= n && std::memcmp(s.data(), prefix, n) == 0;
}

// Minimal percent-decode for query strings + userinfo. Tolerates
// invalid escapes by passing them through verbatim.
std::string percent_decode(const std::string& s) {
    std::string out;
    out.reserve(s.size());
    for (size_t i = 0; i < s.size(); ++i) {
        if (s[i] == '%' && i + 2 < s.size()) {
            auto hex = [](char c) -> int {
                if (c >= '0' && c <= '9') return c - '0';
                if (c >= 'a' && c <= 'f') return c - 'a' + 10;
                if (c >= 'A' && c <= 'F') return c - 'A' + 10;
                return -1;
            };
            int hi = hex(s[i + 1]);
            int lo = hex(s[i + 2]);
            if (hi >= 0 && lo >= 0) {
                out.push_back(static_cast<char>((hi << 4) | lo));
                i += 2;
                continue;
            }
        }
        out.push_back(s[i]);
    }
    return out;
}

std::map<std::string, std::string> parse_query(const std::string& q) {
    std::map<std::string, std::string> out;
    if (q.empty()) return out;
    size_t i = 0;
    while (i < q.size()) {
        size_t amp = q.find('&', i);
        std::string pair = q.substr(i, (amp == std::string::npos ? q.size() : amp) - i);
        size_t eq = pair.find('=');
        std::string k = (eq == std::string::npos) ? pair : pair.substr(0, eq);
        std::string v = (eq == std::string::npos) ? std::string() : pair.substr(eq + 1);
        out[percent_decode(k)] = percent_decode(v);
        if (amp == std::string::npos) break;
        i = amp + 1;
    }
    return out;
}

std::string embedded_file_path(std::string path) {
#ifdef _WIN32
    if (path.size() >= 4 && path[0] == '/' &&
        std::isalpha(static_cast<unsigned char>(path[1])) && path[2] == ':' &&
        (path[3] == '/' || path[3] == '\\')) {
        path.erase(0, 1);
    }
#endif
    return path;
}

// scheme://[user[:pass]@]host[:port][/path][?query]
struct RawUri {
    std::string scheme;
    std::string user;
    std::string pass;
    std::string host;
    std::string port;
    std::string path;
    std::string query;
};

std::optional<RawUri> raw_parse(const std::string& uri) {
    auto sep = uri.find("://");
    if (sep == std::string::npos) return std::nullopt;
    RawUri r;
    r.scheme = to_lower(uri.substr(0, sep));
    std::string rest = uri.substr(sep + 3);

    // split path/query off the authority
    size_t path_start = rest.find_first_of("/?");
    std::string authority;
    std::string tail;
    if (path_start == std::string::npos) {
        authority = rest;
    } else {
        authority = rest.substr(0, path_start);
        tail = rest.substr(path_start);
    }

    // userinfo
    auto at = authority.find('@');
    std::string hostport;
    if (at != std::string::npos) {
        std::string userinfo = authority.substr(0, at);
        hostport = authority.substr(at + 1);
        auto col = userinfo.find(':');
        if (col != std::string::npos) {
            r.user = userinfo.substr(0, col);
            r.pass = userinfo.substr(col + 1);
        } else {
            r.user = userinfo;
        }
    } else {
        hostport = authority;
    }

    // host:port (no IPv6 literal support here — keep small)
    auto col = hostport.rfind(':');
    if (col != std::string::npos && col != 0) {
        r.host = hostport.substr(0, col);
        r.port = hostport.substr(col + 1);
    } else {
        r.host = hostport;
    }

    // path / query
    if (!tail.empty()) {
        auto q = tail.find('?');
        if (q == std::string::npos) {
            r.path = tail;
        } else {
            r.path = tail.substr(0, q);
            r.query = tail.substr(q + 1);
        }
    }
    return r;
}

UrlKind resolve_kind(const std::string& proto) {
    if (proto.empty() || proto == "red" || proto == "redwire" || proto == "grpc") return UrlKind::Red;
    if (proto == "reds" || proto == "redwires" || proto == "grpcs") return UrlKind::Reds;
    if (proto == "http") return UrlKind::Http;
    if (proto == "https") return UrlKind::Https;
    throw RedDBError(ErrorCode::UnsupportedScheme,
                     "unknown proto='" + proto + "'. Supported: red | reds | grpc | grpcs | http | https");
}

} // namespace

uint16_t default_port_for(UrlKind kind) {
    switch (kind) {
        case UrlKind::Http: return 5000;
        case UrlKind::Https: return 55555;
        case UrlKind::Red: return 5050;
        case UrlKind::Reds: return 5050;
        case UrlKind::Embedded: return 0;
    }
    return 0;
}

ParsedUri parse_uri(const std::string& uri) {
    if (uri.empty()) {
        throw RedDBError(ErrorCode::InvalidUri,
                         "connect() requires a URI string (e.g. 'red://localhost:5050')");
    }

    // Embedded aliases are parsed independently of whether this build linked
    // the optional engine. This keeps URI semantics stable across packages.
    if (uri == "memory://" || uri == "memory:" ||
        uri == "red://" || uri == "red:" || uri == "red:/" ||
        uri == "red://memory" || uri == "red://memory/" ||
        uri == "red://:memory" || uri == "red://:memory:") {
        ParsedUri out;
        out.kind = UrlKind::Embedded;
        out.original_uri = uri;
        return out;
    }
    if (uri == "tmp:" || uri == "tmp://") {
        ParsedUri out;
        out.kind = UrlKind::Embedded;
        out.path = "tmp://";
        out.original_uri = uri;
        return out;
    }
    if (starts_with(uri, "red:///")) {
        ParsedUri out;
        out.kind = UrlKind::Embedded;
        out.path = uri.substr(std::strlen("red://"));
        out.original_uri = uri;
        return out;
    }
    if (starts_with(uri, "file://")) {
        std::string path = uri.substr(std::strlen("file://"));
        if (path.empty()) {
            throw RedDBError(ErrorCode::InvalidUri,
                             "file:// URI is missing a path: '" + uri + "'");
        }
        ParsedUri out;
        out.kind = UrlKind::Embedded;
        out.path = embedded_file_path(std::move(path));
        out.original_uri = uri;
        return out;
    }

    auto raw = raw_parse(uri);
    if (!raw) {
        throw RedDBError(ErrorCode::InvalidUri, "failed to parse URI '" + uri + "'");
    }

    ParsedUri out;
    out.original_uri = uri;
    out.params = parse_query(raw->query);

    const auto param = [&out](const char* name) {
        auto it = out.params.find(name);
        return it == out.params.end() ? std::string() : to_lower(it->second);
    };
    const UrlKind proto = resolve_kind(param("proto"));
    if (raw->scheme == "red" || raw->scheme == "grpc") {
        // The proto query param can override the plain scheme (matches JS).
        out.kind = proto;
    } else if (raw->scheme == "reds" || raw->scheme == "grpcs") {
        // Explicit secure scheme — TLS regardless of proto override.
        out.kind = UrlKind::Reds;
    } else if (raw->scheme == "http") {
        out.kind = UrlKind::Http;
    } else if (raw->scheme == "https") {
        out.kind = UrlKind::Https;
    } else {
        throw RedDBError(ErrorCode::UnsupportedScheme,
                         "unsupported URI scheme '" + raw->scheme + "': '" + uri + "'");
    }

    // An address that asks for TLS gets it or is an error. A TLS transport in
    // `proto=`, `tls=true|1` and every `sslmode=` except `disable` mean the
    // same as the TLS scheme. TLS always checks the certificate and the host
    // name. `ca`, `cert` and `key` need TLS.
    bool secure = proto == UrlKind::Reds || proto == UrlKind::Https;
    if (out.params.count("tls")) {
        const std::string tls = param("tls");
        if (tls == "true" || tls == "1") {
            secure = true;
        } else if (tls != "false" && tls != "0") {
            throw RedDBError(ErrorCode::InvalidUri, "tls='" + tls + "' must be true or false");
        }
    }
    const std::string sslmode = param("sslmode");
    if (sslmode == "require" || sslmode == "verify-ca" || sslmode == "verify-full") {
        secure = true;
    } else if (!sslmode.empty() && sslmode != "disable") {
        throw RedDBError(ErrorCode::InvalidUri, "unknown sslmode='" + sslmode + "'");
    }
    if (secure && out.kind == UrlKind::Red) out.kind = UrlKind::Reds;
    if (secure && out.kind == UrlKind::Http) out.kind = UrlKind::Https;
    if (out.kind == UrlKind::Red || out.kind == UrlKind::Http) {
        for (const char* name : {"ca", "cert", "key"}) {
            if (out.params.count(name)) {
                throw RedDBError(ErrorCode::InvalidUri,
                                 std::string(name) + " needs TLS: use reds:// or https://, or tls=true");
            }
        }
    }

    if (raw->host.empty()) {
        throw RedDBError(ErrorCode::InvalidUri, "URI is missing a host: '" + uri + "'");
    }
    out.host = raw->host;

    if (!raw->port.empty()) {
        try {
            int p = std::stoi(raw->port);
            if (p < 0 || p > 65535) throw std::out_of_range("port");
            out.port = static_cast<uint16_t>(p);
        } catch (...) {
            throw RedDBError(ErrorCode::InvalidUri, "invalid port '" + raw->port + "' in '" + uri + "'");
        }
    } else {
        out.port = default_port_for(out.kind);
    }

    if (!raw->path.empty() && raw->path != "/") {
        out.path = raw->path;
    }
    if (!raw->user.empty()) out.username = percent_decode(raw->user);
    if (!raw->pass.empty()) out.password = percent_decode(raw->pass);

    if (out.params.count("token")) out.token = out.params["token"];
    if (out.params.count("apiKey")) out.api_key = out.params["apiKey"];
    else if (out.params.count("api_key")) out.api_key = out.params["api_key"];
    if (out.params.count("loginUrl")) out.login_url = out.params["loginUrl"];
    else if (out.params.count("login_url")) out.login_url = out.params["login_url"];

    return out;
}

} // namespace reddb
