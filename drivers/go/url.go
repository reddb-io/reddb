package reddb

import (
	"fmt"
	"net/url"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

// Kind enumerates the transports a parsed URI can resolve to. Mirrors
// drivers/js/src/url.js so the URI grammar is the same on every driver.
type Kind string

const (
	KindEmbedded Kind = "embedded"
	KindRedWire  Kind = "redwire"
	KindRedWires Kind = "redwires"
	KindHTTP     Kind = "http"
	KindHTTPS    Kind = "https"
	KindGRPC     Kind = "grpc"
	KindGRPCS    Kind = "grpcs"
)

// ParsedURI is the normalised representation of a connection string. Only the
// fields that apply to the resolved Kind are populated.
type ParsedURI struct {
	Kind     Kind
	Host     string
	Port     int
	Path     string
	Username string
	Password string
	Token    string
	APIKey   string
	LoginURL string
	Params   url.Values
	Original string
}

// ParseURI normalises any connection string the driver accepts.
//
//	red://[user[:pass]@]host[:port]/?...   plain RedWire (default port 5050)
//	reds://...                              RedWire over TLS
//	http://...   https://...                HTTP / HTTPS REST
//	memory://  red://memory                 embedded in-memory
//	file:///path/to/file.rdb  red:///path   embedded single-file
func ParseURI(uri string) (*ParsedURI, error) {
	if uri == "" {
		return nil, NewError(CodeUnparseableURI, "uri is empty")
	}

	switch {
	case uri == "memory:" || uri == "memory://":
		return &ParsedURI{Kind: KindEmbedded, Original: uri}, nil
	case uri == "tmp:" || uri == "tmp://":
		return &ParsedURI{Kind: KindEmbedded, Path: "tmp://", Original: uri}, nil
	case strings.HasPrefix(strings.ToLower(uri), "file://"):
		return parseFileURI(uri)
	case isRedScheme(uri):
		return parseRedURI(uri)
	case strings.HasPrefix(uri, "reds://"):
		return parseRemoteURI(uri, KindRedWires, defaultPortFor(KindRedWires))
	case strings.HasPrefix(uri, "grpc://"):
		return parseRemoteURI(uri, KindGRPC, defaultPortFor(KindGRPC))
	case strings.HasPrefix(uri, "grpcs://"):
		return parseRemoteURI(uri, KindGRPCS, defaultPortFor(KindGRPCS))
	case strings.HasPrefix(uri, "http://"):
		return parseRemoteURI(uri, KindHTTP, defaultPortFor(KindHTTP))
	case strings.HasPrefix(uri, "https://"):
		return parseRemoteURI(uri, KindHTTPS, defaultPortFor(KindHTTPS))
	}

	return nil, NewError(CodeUnsupportedScheme, fmt.Sprintf("unsupported uri: %q", uri))
}

func isRedScheme(uri string) bool {
	return strings.HasPrefix(uri, "red://") || uri == "red:" || uri == "red:/"
}

// parseRedURI handles every red:// shape, including embedded variants.
func parseRedURI(uri string) (*ParsedURI, error) {
	// `red://memory`, `red://:memory`, `red://:memory:` are all aliases for
	// embedded in-memory. `red:///path` is embedded with a filesystem path.
	switch uri {
	case "red:", "red:/", "red://", "red://memory", "red://memory/",
		"red://:memory", "red://:memory:":
		return &ParsedURI{Kind: KindEmbedded, Original: uri}, nil
	}
	if strings.HasPrefix(uri, "red:///") {
		return &ParsedURI{
			Kind:     KindEmbedded,
			Path:     filepath.FromSlash(strings.TrimPrefix(uri, "red://")),
			Original: uri,
		}, nil
	}

	// Strip `red://` and parse what's left as `host[:port]/path?query`.
	rest := strings.TrimPrefix(uri, "red://")
	parsed, err := url.Parse("red://" + rest)
	if err != nil {
		return nil, WrapError(CodeUnparseableURI, "failed to parse uri", err)
	}

	params := parsed.Query()
	proto := strings.ToLower(params.Get("proto"))
	kind, err := resolveKind(proto)
	if err != nil {
		return nil, err
	}
	if kind, err = withTLSParam(kind, params); err != nil {
		return nil, err
	}

	port := 0
	if parsed.Port() != "" {
		n, perr := strconv.Atoi(parsed.Port())
		if perr != nil {
			return nil, WrapError(CodeUnparseableURI, "invalid port", perr)
		}
		port = n
	} else {
		port = defaultPortFor(kind)
	}

	path := ""
	if parsed.Path != "" && parsed.Path != "/" {
		path = parsed.Path
	}

	out := &ParsedURI{
		Kind:     kind,
		Host:     parsed.Hostname(),
		Port:     port,
		Path:     path,
		Token:    firstNonEmpty(params.Get("token")),
		APIKey:   firstNonEmpty(params.Get("apiKey"), params.Get("api_key")),
		LoginURL: firstNonEmpty(params.Get("loginUrl"), params.Get("login_url")),
		Params:   params,
		Original: uri,
	}
	if u := parsed.User; u != nil {
		out.Username = u.Username()
		if pw, ok := u.Password(); ok {
			out.Password = pw
		}
	}
	if out.Host == "" {
		return nil, NewError(CodeUnparseableURI,
			fmt.Sprintf("uri missing host: %q", uri))
	}
	return out, nil
}

func parseFileURI(uri string) (*ParsedURI, error) {
	parsed, err := url.Parse(uri)
	if err != nil {
		return nil, WrapError(CodeUnparseableURI, "failed to parse embedded file uri", err)
	}
	if parsed.Host != "" && parsed.Host != "localhost" {
		return nil, NewError(CodeUnparseableURI, "embedded file uri must not name a remote host")
	}
	if parsed.Path == "" {
		return nil, NewError(CodeUnparseableURI, "embedded file uri is missing a path")
	}
	path := filepath.FromSlash(parsed.Path)
	if runtime.GOOS == "windows" && len(path) >= 3 && path[0] == '\\' && path[2] == ':' {
		path = path[1:]
	}
	return &ParsedURI{Kind: KindEmbedded, Path: path, Original: uri}, nil
}

// parseRemoteURI handles reds://, http://, https://. The kind is fixed at the
// scheme level; query params still drive token / apiKey / loginUrl.
func parseRemoteURI(uri string, kind Kind, defaultPort int) (*ParsedURI, error) {
	parsed, err := url.Parse(uri)
	if err != nil {
		return nil, WrapError(CodeUnparseableURI, "failed to parse uri", err)
	}
	params := parsed.Query()
	plain := kind
	if kind, err = withTLSParam(kind, params); err != nil {
		return nil, err
	}
	port := defaultPort
	if kind != plain {
		port = defaultPortFor(kind)
	}
	if parsed.Port() != "" {
		n, perr := strconv.Atoi(parsed.Port())
		if perr != nil {
			return nil, WrapError(CodeUnparseableURI, "invalid port", perr)
		}
		port = n
	}
	host := parsed.Hostname()
	if host == "" {
		return nil, NewError(CodeUnparseableURI,
			fmt.Sprintf("uri missing host: %q", uri))
	}
	path := ""
	if parsed.Path != "" && parsed.Path != "/" {
		path = parsed.Path
	}

	out := &ParsedURI{
		Kind:     kind,
		Host:     host,
		Port:     port,
		Path:     path,
		Token:    firstNonEmpty(params.Get("token")),
		APIKey:   firstNonEmpty(params.Get("apiKey"), params.Get("api_key")),
		LoginURL: firstNonEmpty(params.Get("loginUrl"), params.Get("login_url")),
		Params:   params,
		Original: uri,
	}
	if u := parsed.User; u != nil {
		out.Username = u.Username()
		if pw, ok := u.Password(); ok {
			out.Password = pw
		}
	}
	return out, nil
}

// withTLSParam makes sure that an address that asks for TLS gets it or is an
// error. A TLS transport in `proto=`, `tls=true|1` and every `sslmode=` except
// `disable` mean the same as the TLS scheme. TLS always checks the certificate
// and the host name. `ca`, `cert` and `key` need TLS.
func withTLSParam(kind Kind, params url.Values) (Kind, error) {
	proto, err := resolveKind(strings.ToLower(params.Get("proto")))
	if err != nil {
		return "", err
	}
	secure := !isPlain(proto)
	for _, value := range params["tls"] {
		switch strings.ToLower(value) {
		case "true", "1":
			secure = true
		case "false", "0":
		default:
			return "", NewError(CodeUnparseableURI,
				fmt.Sprintf("tls=%q must be true or false", value))
		}
	}
	for _, value := range params["sslmode"] {
		switch strings.ToLower(value) {
		case "require", "verify-ca", "verify-full":
			secure = true
		case "", "disable":
		default:
			return "", NewError(CodeUnparseableURI, fmt.Sprintf("unknown sslmode=%q", value))
		}
	}
	if secure {
		switch kind {
		case KindRedWire:
			return KindRedWires, nil
		case KindHTTP:
			return KindHTTPS, nil
		case KindGRPC:
			return KindGRPCS, nil
		}
	}
	for _, name := range []string{"ca", "cert", "key"} {
		if params.Has(name) && isPlain(kind) {
			return "", NewError(CodeUnparseableURI,
				name+" needs TLS: use a TLS scheme such as reds://, or tls=true")
		}
	}
	return kind, nil
}

func isPlain(kind Kind) bool {
	return kind == KindRedWire || kind == KindHTTP || kind == KindGRPC
}

func resolveKind(proto string) (Kind, error) {
	switch proto {
	case "", "red", "redwire":
		return KindRedWire, nil
	case "reds", "redwires":
		return KindRedWires, nil
	case "http":
		return KindHTTP, nil
	case "https":
		return KindHTTPS, nil
	case "grpc":
		return KindGRPC, nil
	case "grpcs":
		return KindGRPCS, nil
	default:
		return "", NewError(CodeUnsupportedProto,
			fmt.Sprintf("unknown proto=%q. Supported: red | reds | http | https | grpc | grpcs", proto))
	}
}

func defaultPortFor(k Kind) int {
	switch k {
	case KindRedWire, KindRedWires:
		return 5050
	case KindHTTP:
		return 5000
	case KindHTTPS:
		return 55555
	case KindGRPC:
		return 55055
	case KindGRPCS:
		return 55555
	}
	return 0
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// HTTPBaseURL renders the parsed URI as the base URL used by httpx.Client. Only
// valid for HTTP / HTTPS kinds — other transports return an empty string.
func (p *ParsedURI) HTTPBaseURL() string {
	switch p.Kind {
	case KindHTTP:
		return fmt.Sprintf("http://%s:%d%s", p.Host, p.Port, p.Path)
	case KindHTTPS:
		return fmt.Sprintf("https://%s:%d%s", p.Host, p.Port, p.Path)
	}
	return ""
}

// DeriveLoginURL returns the explicit `loginUrl=` override if set, otherwise
// `<scheme>://host:port/auth/login` derived from an HTTP-shaped URI. RedWire
// kinds default to https://host/auth/login because RedWire itself doesn't
// expose login.
func (p *ParsedURI) DeriveLoginURL() (string, error) {
	if p.LoginURL != "" {
		return p.LoginURL, nil
	}
	if p.Host == "" {
		return "", NewError(CodeUnparseableURI,
			"cannot derive loginUrl without a host; pass loginUrl=...")
	}
	switch p.Kind {
	case KindHTTP, KindHTTPS:
		return fmt.Sprintf("%s://%s:%d/auth/login", string(p.Kind), p.Host, p.Port), nil
	}
	return fmt.Sprintf("https://%s/auth/login", p.Host), nil
}
