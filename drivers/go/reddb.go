package reddb

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/reddb-io/reddb-go/grpcx"
	"github.com/reddb-io/reddb-go/httpx"
	contract "github.com/reddb-io/reddb-go/internal/routing"
	"github.com/reddb-io/reddb-go/redwire"
)

const HashSlotCount = contract.HashSlotCount

type HashSlotGoldenVector = contract.HashSlotGoldenVector

var HashSlotGoldenVectors = contract.HashSlotGoldenVectors

func HashShardKeyToSlot(shardKey []byte) uint16 {
	return contract.HashShardKeyToSlot(shardKey)
}

func HashShardKeyToRangeKey(shardKey []byte) [2]byte {
	return contract.HashShardKeyToRangeKey(shardKey)
}

type ConnectionMode string

const (
	ModeReadWrite ConnectionMode = "read-write"
	ModeReadOnly  ConnectionMode = "read-only"
)

type RoutingMode string

const (
	RoutingAuto           RoutingMode = "auto"
	RoutingDirect         RoutingMode = "direct"
	RoutingSingleEndpoint RoutingMode = "single-endpoint"
)

type Conn interface {
	Query(ctx context.Context, sql string, params ...any) ([]byte, error)
	Exec(ctx context.Context, sql string, params ...any) (Result, error)
	Insert(ctx context.Context, collection string, payload any) error
	BulkInsert(ctx context.Context, collection string, rows []any) (*BulkInsertResult, error)
	Get(ctx context.Context, collection, id string) ([]byte, error)
	Delete(ctx context.Context, collection, id string) error
	Ping(ctx context.Context) error
	Close() error
}

type BulkInsertResult struct {
	Affected uint64   `json:"affected"`
	IDs      []string `json:"ids,omitempty"`
}

type Result struct {
	Affected uint64          `json:"affected"`
	Raw      json.RawMessage `json:"-"`
}

func (r Result) RowsAffected() uint64 { return r.Affected }

type Options struct {
	ClientName string
	DialTimeout time.Duration
	HTTPTimeout time.Duration
	TLSRootCAs *x509.CertPool
	TLSCertificates []tls.Certificate
	TLSInsecureSkipVerify bool
	TLSServerName string
	Token string
	Username string
	Password string
	JWT string
	Mode ConnectionMode
	Routing RoutingMode
	MaxLag    time.Duration
	HasMaxLag bool
	AllowPrimaryFallback *bool
	ClusterHTTPSeed string
}

type Option func(*Options)

func WithClientName(name string) Option {
	return func(o *Options) { o.ClientName = name }
}

func WithToken(token string) Option {
	return func(o *Options) { o.Token = token }
}

func WithBasicAuth(username, password string) Option {
	return func(o *Options) {
		o.Username = username
		o.Password = password
	}
}

func WithJWT(jwt string) Option {
	return func(o *Options) { o.JWT = jwt }
}

func WithDialTimeout(d time.Duration) Option {
	return func(o *Options) { o.DialTimeout = d }
}

func WithHTTPTimeout(d time.Duration) Option {
	return func(o *Options) { o.HTTPTimeout = d }
}

func WithTLSConfig(rootCAs *x509.CertPool, certs []tls.Certificate, serverName string, insecure bool) Option {
	return func(o *Options) {
		o.TLSRootCAs = rootCAs
		o.TLSCertificates = certs
		o.TLSServerName = serverName
		o.TLSInsecureSkipVerify = insecure
	}
}

func WithMode(mode ConnectionMode) Option {
	return func(o *Options) { o.Mode = mode }
}

func WithRouting(routing RoutingMode) Option {
	return func(o *Options) { o.Routing = routing }
}

func WithMaxLag(d time.Duration) Option {
	return func(o *Options) {
		o.MaxLag = d
		o.HasMaxLag = true
	}
}

func WithAllowPrimaryFallback(allow bool) Option {
	return func(o *Options) {
		v := allow
		o.AllowPrimaryFallback = &v
	}
}

func WithClusterHTTPSeed(seed string) Option {
	return func(o *Options) { o.ClusterHTTPSeed = seed }
}

func Connect(ctx context.Context, uri string, opts ...Option) (Conn, error) {
	o := Options{}
	for _, fn := range opts {
		fn(&o)
	}

	parsed, err := ParseURI(uri)
	if err != nil {
		return nil, err
	}
	if o.Token == "" && parsed.Token != "" {
		o.Token = parsed.Token
	}
	if o.Token == "" && parsed.APIKey != "" {
		o.Token = parsed.APIKey
	}
	if o.Username == "" && parsed.Username != "" {
		o.Username = parsed.Username
	}
	if o.Password == "" && parsed.Password != "" {
		o.Password = parsed.Password
	}

	if parsed.Kind == KindEmbedded {
		return connectEmbedded(parsed.Path)
	}
	if isPlain(parsed.Kind) && (o.TLSRootCAs != nil || len(o.TLSCertificates) > 0 ||
		o.TLSServerName != "" || o.TLSInsecureSkipVerify) {
		return nil, NewError(CodeUnparseableURI,
			"WithTLSConfig needs TLS: use a TLS scheme such as reds://, or tls=true")
	}
	return connectRouted(ctx, parsed, &o)
}

func connectDirect(ctx context.Context, parsed *ParsedURI, o *Options) (Conn, error) {
	switch parsed.Kind {
	case KindRedWire, KindRedWires:
		return connectRedWire(ctx, parsed, o)
	case KindGRPC, KindGRPCS:
		return connectGRPC(ctx, parsed, o)
	case KindHTTP, KindHTTPS:
		return connectHTTP(ctx, parsed, o)
	case KindEmbedded:
		return connectEmbedded(parsed.Path)
	}
	return nil, NewError(CodeUnsupportedScheme,
		fmt.Sprintf("kind %q has no transport", parsed.Kind))
}

func connectRedWire(ctx context.Context, p *ParsedURI, o *Options) (Conn, error) {
	auth := redwire.AuthCreds{Method: redwire.AuthAnonymous}
	switch {
	case o.JWT != "":
		auth = redwire.AuthCreds{Method: redwire.AuthOAuthJWT, JWT: o.JWT}
	case o.Username != "" && o.Password != "":
		auth = redwire.AuthCreds{
			Method:   redwire.AuthScram,
			Username: o.Username,
			Password: o.Password,
		}
	case o.Token != "":
		auth = redwire.AuthCreds{Method: redwire.AuthBearer, Token: o.Token}
	}

	connOpts := redwire.ConnOptions{
		Host:        p.Host,
		Port:        p.Port,
		Auth:        auth,
		ClientName:  o.ClientName,
		DialTimeout: o.DialTimeout,
		ReadOnly:    o.Mode == ModeReadOnly,
	}
	if p.Kind == KindRedWires {
		connOpts.TLS = &redwire.TLSConfig{
			ServerName:         o.TLSServerName,
			RootCAs:            o.TLSRootCAs,
			Certificates:       o.TLSCertificates,
			InsecureSkipVerify: o.TLSInsecureSkipVerify,
		}
	}
	c, err := redwire.Dial(ctx, connOpts)
	if err != nil {
		return nil, WrapError(CodeNetwork, "redwire dial", err)
	}
	return &redwireFacade{conn: c}, nil
}

type redwireFacade struct {
	conn *redwire.Conn
}

func mapRedwireError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, redwire.ErrParamsUnsupported) {
		return NewError(CodeParamsUnsupported, err.Error())
	}
	var roErr *redwire.ReadOnlyError
	if errors.As(err, &roErr) {
		return WrapError(CodeReadOnly, roErr.Message, err)
	}
	var moved *redwire.MovedRedirectError
	if errors.As(err, &moved) {
		return WrapError(CodeMoved, moved.Reason, err)
	}
	return err
}

func (r *redwireFacade) Query(ctx context.Context, sql string, params ...any) ([]byte, error) {
	body, err := r.conn.Query(ctx, sql, params...)
	if err != nil {
		return nil, mapRedwireError(err)
	}
	return body, nil
}
func (r *redwireFacade) Exec(ctx context.Context, sql string, params ...any) (Result, error) {
	body, err := r.Query(ctx, sql, params...)
	if err != nil {
		return Result{}, err
	}
	return execResultFromJSON(body)
}
func (r *redwireFacade) Insert(ctx context.Context, collection string, payload any) error {
	return mapRedwireError(r.conn.Insert(ctx, collection, payload))
}
func (r *redwireFacade) BulkInsert(ctx context.Context, collection string, rows []any) (*BulkInsertResult, error) {
	result, err := r.conn.BulkInsert(ctx, collection, rows)
	if err != nil {
		return nil, mapRedwireError(err)
	}
	return &BulkInsertResult{Affected: result.Affected, IDs: result.IDs}, nil
}
func (r *redwireFacade) Get(ctx context.Context, collection, id string) ([]byte, error) {
	body, err := r.conn.Get(ctx, collection, id)
	if err != nil {
		return nil, mapRedwireError(err)
	}
	return body, nil
}
func (r *redwireFacade) Delete(ctx context.Context, collection, id string) error {
	return mapRedwireError(r.conn.Delete(ctx, collection, id))
}
func (r *redwireFacade) Ping(ctx context.Context) error { return r.conn.Ping(ctx) }
func (r *redwireFacade) Close() error                   { return r.conn.Close() }

func connectHTTP(ctx context.Context, p *ParsedURI, o *Options) (Conn, error) {
	c, err := httpx.NewClient(httpx.Options{
		BaseURL:            p.HTTPBaseURL(),
		Token:              o.Token,
		Timeout:            o.HTTPTimeout,
		RootCAs:            o.TLSRootCAs,
		Certificates:       o.TLSCertificates,
		InsecureSkipVerify: o.TLSInsecureSkipVerify,
		UserAgent:          o.ClientName,
		ReadOnly:           o.Mode == ModeReadOnly,
	})
	if err != nil {
		return nil, WrapError(CodeNetwork, "http client", err)
	}
	if o.Token == "" && o.Username != "" && o.Password != "" {
		if _, err := c.Login(ctx, o.Username, o.Password); err != nil {
			return nil, WrapError(CodeAuthRefused, "http login", err)
		}
	}
	return &httpFacade{c: c}, nil
}

type httpFacade struct{ c *httpx.Client }

func mapHTTPError(err error) error {
	if err == nil {
		return nil
	}
	var respErr *httpx.ResponseError
	if errors.As(err, &respErr) {
		if respErr.Status == 421 {
			moved := &redwire.MovedRedirectError{Reason: respErr.Message}
			if obj, ok := respErr.Body.(map[string]any); ok {
				if bs, merr := json.Marshal(obj); merr == nil {
					_ = json.Unmarshal(bs, moved)
				}
			}
			return WrapError(CodeMoved, moved.Reason, moved)
		}
		if respErr.Status == 403 {
			lower := strings.ToLower(respErr.Message)
			if strings.EqualFold(respErr.Code, "read_only") ||
				strings.EqualFold(respErr.Code, "READ_ONLY") ||
				strings.Contains(lower, "read-only") ||
				strings.Contains(lower, "read only") {
				return WrapError(CodeReadOnly, respErr.Message, err)
			}
		}
	}
	return err
}

func (h *httpFacade) Query(ctx context.Context, sql string, params ...any) ([]byte, error) {
	httpParams, err := convertParamsForHTTP(params)
	if err != nil {
		return nil, NewError(CodeParamsUnsupported, err.Error())
	}
	out, err := h.c.Query(ctx, sql, httpParams...)
	if err != nil {
		return nil, mapHTTPError(err)
	}
	return jsonBytes(out)
}
func (h *httpFacade) Exec(ctx context.Context, sql string, params ...any) (Result, error) {
	body, err := h.Query(ctx, sql, params...)
	if err != nil {
		return Result{}, err
	}
	return execResultFromJSON(body)
}

func convertParamsForHTTP(params []any) ([]any, error) {
	if len(params) == 0 {
		return nil, nil
	}
	out := make([]any, len(params))
	for i, p := range params {
		switch v := p.(type) {
		case redwire.UUID:
			out[i] = httpx.UUID(v)
		default:
			out[i] = v
		}
	}
	return out, nil
}
func (h *httpFacade) Insert(ctx context.Context, collection string, payload any) error {
	_, err := h.c.Insert(ctx, collection, payload)
	return mapHTTPError(err)
}
func (h *httpFacade) BulkInsert(ctx context.Context, collection string, rows []any) (*BulkInsertResult, error) {
	out, err := h.c.BulkInsert(ctx, collection, rows)
	if err != nil {
		return nil, mapHTTPError(err)
	}
	return parseBulkInsertResult(out)
}
func (h *httpFacade) Get(ctx context.Context, collection, id string) ([]byte, error) {
	out, err := h.c.Get(ctx, collection, id)
	if err != nil {
		return nil, mapHTTPError(err)
	}
	return jsonBytes(out)
}
func (h *httpFacade) Delete(ctx context.Context, collection, id string) error {
	_, err := h.c.Delete(ctx, collection, id)
	return mapHTTPError(err)
}
func (h *httpFacade) Ping(ctx context.Context) error {
	_, err := h.c.Health(ctx)
	return err
}
func (h *httpFacade) Close() error { return h.c.Close() }

func jsonBytes(v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	if bs, ok := v.([]byte); ok {
		return bs, nil
	}
	return json.Marshal(v)
}

func execResultFromJSON(body []byte) (Result, error) {
	result := Result{Raw: append(json.RawMessage(nil), body...)}
	if len(body) == 0 {
		return result, nil
	}
	obj, err := decodeBody(body)
	if err != nil {
		return Result{}, err
	}
	result.Affected = affectedFromMap(obj)
	if result.Affected == 0 {
		if nested, ok := obj["result"].(map[string]any); ok {
			result.Affected = affectedFromMap(nested)
		}
	}
	return result, nil
}

func affectedFromMap(obj map[string]any) uint64 {
	for _, key := range []string{"affected_rows", "affected"} {
		switch v := obj[key].(type) {
		case float64:
			if v > 0 {
				return uint64(v)
			}
		case json.Number:
			n, _ := v.Int64()
			if n > 0 {
				return uint64(n)
			}
		}
	}
	return 0
}

func parseBulkInsertResult(v any) (*BulkInsertResult, error) {
	obj, ok := v.(map[string]any)
	if !ok {
		bs, err := jsonBytes(v)
		if err != nil {
			return nil, err
		}
		if len(bs) == 0 {
			return &BulkInsertResult{}, nil
		}
		obj, err = decodeBody(bs)
		if err != nil {
			return nil, err
		}
	}
	result := &BulkInsertResult{}
	switch affected := obj["affected"].(type) {
	case float64:
		result.Affected = uint64(affected)
	case json.Number:
		n, _ := affected.Int64()
		result.Affected = uint64(n)
	case int64:
		result.Affected = uint64(affected)
	case uint64:
		result.Affected = affected
	}
	if rawIDs, ok := obj["ids"].([]any); ok {
		result.IDs = make([]string, 0, len(rawIDs))
		for _, raw := range rawIDs {
			switch id := raw.(type) {
			case string:
				result.IDs = append(result.IDs, id)
			case float64:
				result.IDs = append(result.IDs, strconv.FormatUint(uint64(id), 10))
			case json.Number:
				result.IDs = append(result.IDs, id.String())
			case int64:
				result.IDs = append(result.IDs, strconv.FormatInt(id, 10))
			case uint64:
				result.IDs = append(result.IDs, strconv.FormatUint(id, 10))
			}
		}
	}
	return result, nil
}

func connectGRPC(ctx context.Context, p *ParsedURI, o *Options) (Conn, error) {
	c, err := grpcx.Dial(ctx, grpcx.Options{
		Addr:                  net.JoinHostPort(p.Host, strconv.Itoa(p.Port)),
		Token:                 o.Token,
		Timeout:               o.DialTimeout,
		TLSRootCAs:            o.TLSRootCAs,
		TLSCertificates:       o.TLSCertificates,
		TLSInsecureSkipVerify: o.TLSInsecureSkipVerify,
		TLSServerName:         o.TLSServerName,
		Plaintext:             p.Kind == KindGRPC,
	})
	if err != nil {
		return nil, WrapError(CodeNetwork, "grpc dial", err)
	}
	return &grpcFacade{c: c}, nil
}

type grpcFacade struct{ c *grpcx.Client }

func (g *grpcFacade) Query(ctx context.Context, sql string, params ...any) ([]byte, error) {
	reply, err := g.c.Query(ctx, sql, params...)
	if err != nil {
		return nil, WrapError(CodeEngine, "grpc query", err)
	}
	return []byte(reply.GetResultJson()), nil
}

func (g *grpcFacade) Exec(ctx context.Context, sql string, params ...any) (Result, error) {
	body, err := g.Query(ctx, sql, params...)
	if err != nil {
		return Result{}, err
	}
	return execResultFromJSON(body)
}

func (g *grpcFacade) Insert(context.Context, string, any) error {
	return NewError(CodeProtocol, "grpc Insert is not implemented in the Go driver")
}

func (g *grpcFacade) BulkInsert(context.Context, string, []any) (*BulkInsertResult, error) {
	return nil, NewError(CodeProtocol, "grpc BulkInsert is not implemented in the Go driver")
}

func (g *grpcFacade) Get(context.Context, string, string) ([]byte, error) {
	return nil, NewError(CodeProtocol, "grpc Get is not implemented in the Go driver")
}

func (g *grpcFacade) Delete(context.Context, string, string) error {
	return NewError(CodeProtocol, "grpc Delete is not implemented in the Go driver")
}

func (g *grpcFacade) Ping(ctx context.Context) error { return g.c.Ping(ctx) }
func (g *grpcFacade) Close() error                   { return g.c.Close() }
