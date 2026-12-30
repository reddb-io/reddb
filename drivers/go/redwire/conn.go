package redwire

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	contract "github.com/reddb-io/reddb-go/internal/routing"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	Magic            byte = 0xFE
	SupportedVersion byte = 0x01
)

type AuthMethod int

const (
	AuthAnonymous AuthMethod = iota
	AuthBearer
	AuthScram
	AuthOAuthJWT
)

type AuthCreds struct {
	Method   AuthMethod
	Token    string
	Username string
	Password string
	JWT      string
}

type TLSConfig struct {
	ServerName string
	RootCAs *x509.CertPool
	Certificates []tls.Certificate
	InsecureSkipVerify bool
}

type ConnOptions struct {
	Host        string
	Port        int
	Auth        AuthCreds
	ClientName  string
	TLS         *TLSConfig
	DialTimeout time.Duration
	ReadOnly bool
}

type MovedRedirectError struct {
	Collection     string  `json:"collection"`
	RangeID        uint64  `json:"range_id"`
	Slot           *uint64 `json:"slot,omitempty"`
	OwnerAddr      string  `json:"owner_addr"`
	OwnershipEpoch uint64  `json:"ownership_epoch"`
	CatalogVersion uint64  `json:"catalog_version"`
	Reason         string  `json:"reason"`
}

func (e *MovedRedirectError) Error() string {
	if e.Reason != "" {
		return "redwire: moved: " + e.Reason
	}
	return fmt.Sprintf("redwire: moved: collection=%s range=%d owner=%s", e.Collection, e.RangeID, e.OwnerAddr)
}

type ReadOnlyError struct {
	Message string
}

func (e *ReadOnlyError) Error() string { return "redwire: read-only: " + e.Message }

func parseMovedRedirect(payload []byte) *MovedRedirectError {
	moved := &MovedRedirectError{}
	if err := json.Unmarshal(payload, moved); err != nil {
		moved.Reason = string(payload)
	}
	if moved.Reason == "" {
		moved.Reason = "range moved"
	}
	return moved
}

func parseEngineError(op string, payload []byte) error {
	raw := string(payload)
	msg := raw
	var obj map[string]any
	if err := json.Unmarshal(payload, &obj); err == nil {
		if m, ok := obj["message"].(string); ok && m != "" {
			msg = m
		} else if m, ok := obj["error"].(string); ok && m != "" {
			msg = m
		}
		code, _ := obj["code"].(string)
		if code == "" {
			code, _ = obj["error_code"].(string)
		}
		if strings.EqualFold(code, "READ_ONLY") || strings.EqualFold(code, "read_only") {
			return &ReadOnlyError{Message: msg}
		}
	}
	lower := strings.ToLower(msg)
	if strings.Contains(lower, "read-only") || strings.Contains(lower, "read only") || strings.Contains(lower, "read_only") {
		return &ReadOnlyError{Message: msg}
	}
	return fmt.Errorf("redwire: %s: %s", op, msg)
}

type Conn struct {
	raw       net.Conn
	mu        sync.Mutex
	corr      atomic.Uint64
	closed    atomic.Bool
	sessionID string
	username  string
	role      string
	features  uint32
}

type BulkInsertResult struct {
	Affected uint64   `json:"affected"`
	IDs      []string `json:"ids,omitempty"`
}

func Dial(ctx context.Context, opts ConnOptions) (*Conn, error) {
	addr := fmt.Sprintf("%s:%d", opts.Host, opts.Port)
	dialer := &net.Dialer{}
	if opts.DialTimeout > 0 {
		dialer.Timeout = opts.DialTimeout
	}

	var raw net.Conn
	var err error
	if opts.TLS != nil {
		serverName := opts.TLS.ServerName
		if serverName == "" {
			serverName = opts.Host
		}
		cfg := &tls.Config{
			ServerName:         serverName,
			RootCAs:            opts.TLS.RootCAs,
			Certificates:       opts.TLS.Certificates,
			InsecureSkipVerify: opts.TLS.InsecureSkipVerify,
			NextProtos:         []string{"redwire/1"},
		}
		tlsDialer := &tls.Dialer{NetDialer: dialer, Config: cfg}
		raw, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		raw, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, fmt.Errorf("redwire: dial %s: %w", addr, err)
	}

	c := &Conn{raw: raw}
	c.corr.Store(0)

	if dl, ok := ctx.Deadline(); ok {
		_ = raw.SetDeadline(dl)
	}

	if err := c.handshake(opts); err != nil {
		_ = raw.Close()
		return nil, err
	}
	_ = raw.SetDeadline(time.Time{})
	return c, nil
}

func (c *Conn) Features() uint32 { return c.features }

func (c *Conn) SupportsParams() bool {
	return c.features&FeatureParams == FeatureParams
}

func (c *Conn) SupportsTypedMutations() bool {
	return c.features&FeatureTypedMutations == FeatureTypedMutations
}

func (c *Conn) SessionID() string { return c.sessionID }

func (c *Conn) Username() string { return c.username }

func (c *Conn) Role() string { return c.role }

func (c *Conn) nextCorr() uint64 {
	return c.corr.Add(1)
}

func (c *Conn) applyDeadline(ctx context.Context) func() {
	if dl, ok := ctx.Deadline(); ok {
		_ = c.raw.SetDeadline(dl)
		return func() { _ = c.raw.SetDeadline(time.Time{}) }
	}
	_ = c.raw.SetDeadline(time.Time{})
	return func() {}
}

func (c *Conn) writeAll(p []byte) error {
	for len(p) > 0 {
		n, err := c.raw.Write(p)
		if err != nil {
			return err
		}
		p = p[n:]
	}
	return nil
}

func (c *Conn) readFull(p []byte) error {
	_, err := io.ReadFull(c.raw, p)
	return err
}

func (c *Conn) writeFrame(f *Frame) error {
	enc, err := EncodeFrame(f)
	if err != nil {
		return err
	}
	return c.writeAll(enc)
}

func (c *Conn) readFrame() (*Frame, error) {
	var header [FrameHeaderSize]byte
	if err := c.readFull(header[:]); err != nil {
		return nil, err
	}
	length := binary.LittleEndian.Uint32(header[0:4])
	if length < FrameHeaderSize {
		return nil, fmt.Errorf("redwire: server sent length %d", length)
	}
	if length > MaxFrameSize {
		return nil, fmt.Errorf("redwire: server sent oversized frame %d", length)
	}
	buf := make([]byte, length)
	copy(buf[:FrameHeaderSize], header[:])
	if length > FrameHeaderSize {
		if err := c.readFull(buf[FrameHeaderSize:]); err != nil {
			return nil, err
		}
	}
	frame, _, err := DecodeFrame(buf)
	return frame, err
}

func (c *Conn) handshake(opts ConnOptions) error {
	if err := c.writeAll([]byte{Magic, SupportedVersion}); err != nil {
		return fmt.Errorf("redwire: write magic: %w", err)
	}

	methods := authMethodsForCreds(opts.Auth.Method)
	clientName := opts.ClientName
	if clientName == "" {
		clientName = "reddb-go/0.1"
	}
	helloMap := map[string]any{
		"versions":     []int{1},
		"auth_methods": methods,
		"features":     uint32(0),
		"client_name":  clientName,
	}
	if opts.ReadOnly {
		helloMap["features"] = FeatureReadOnly
		helloMap["read_only"] = true
	}
	helloPayload, err := json.Marshal(helloMap)
	if err != nil {
		return fmt.Errorf("redwire: encode hello: %w", err)
	}
	if err := c.writeFrame(NewFrame(KindHello, c.nextCorr(), helloPayload)); err != nil {
		return fmt.Errorf("redwire: write hello: %w", err)
	}

	ack, err := c.readFrame()
	if err != nil {
		return fmt.Errorf("redwire: read hello-ack: %w", err)
	}
	switch ack.Kind {
	case KindHelloAck:
	case KindAuthFail:
		return fmt.Errorf("redwire: auth refused at HelloAck: %s", parseReason(ack.Payload))
	default:
		return fmt.Errorf("redwire: expected HelloAck, got 0x%02x", ack.Kind)
	}
	chosen, err := parseChosenAuth(ack.Payload)
	if err != nil {
		return err
	}
	c.features = parseFeatures(ack.Payload)

	switch chosen {
	case "anonymous":
		if err := c.writeFrame(NewFrame(KindAuthResponse, c.nextCorr(), nil)); err != nil {
			return fmt.Errorf("redwire: write auth-response: %w", err)
		}
	case "bearer":
		if opts.Auth.Method != AuthBearer {
			return errors.New("redwire: server demanded bearer but no token was supplied")
		}
		body, _ := json.Marshal(map[string]any{"token": opts.Auth.Token})
		if err := c.writeFrame(NewFrame(KindAuthResponse, c.nextCorr(), body)); err != nil {
			return fmt.Errorf("redwire: write auth-response: %w", err)
		}
	case "oauth-jwt":
		if opts.Auth.Method != AuthOAuthJWT {
			return errors.New("redwire: server demanded oauth-jwt but no JWT was supplied")
		}
		body, _ := json.Marshal(map[string]any{"jwt": opts.Auth.JWT})
		if err := c.writeFrame(NewFrame(KindAuthResponse, c.nextCorr(), body)); err != nil {
			return fmt.Errorf("redwire: write auth-response: %w", err)
		}
	case "scram-sha-256":
		if opts.Auth.Method != AuthScram {
			return errors.New("redwire: server demanded scram-sha-256 but no credentials were supplied")
		}
		if err := c.runScram(opts.Auth.Username, opts.Auth.Password); err != nil {
			return err
		}
	default:
		return fmt.Errorf("redwire: server picked unsupported auth method: %s", chosen)
	}

	if c.sessionID == "" {
		final, err := c.readFrame()
		if err != nil {
			return fmt.Errorf("redwire: read auth-ok: %w", err)
		}
		switch final.Kind {
		case KindAuthOk:
			c.applyAuthOk(final.Payload)
		case KindAuthFail:
			return fmt.Errorf("redwire: auth refused: %s", parseReason(final.Payload))
		default:
			return fmt.Errorf("redwire: expected AuthOk, got 0x%02x", final.Kind)
		}
	}
	return nil
}

func (c *Conn) runScram(username, password string) error {
	sess, err := NewScramSession(username, password)
	if err != nil {
		return err
	}
	body, _ := json.Marshal(map[string]any{"client_first": sess.ClientFirstMessage()})
	if err := c.writeFrame(NewFrame(KindAuthResponse, c.nextCorr(), body)); err != nil {
		return fmt.Errorf("redwire: scram: write client-first: %w", err)
	}
	req, err := c.readFrame()
	if err != nil {
		return fmt.Errorf("redwire: scram: read server-first: %w", err)
	}
	if req.Kind == KindAuthFail {
		return fmt.Errorf("redwire: scram refused: %s", parseReason(req.Payload))
	}
	if req.Kind != KindAuthRequest {
		return fmt.Errorf("redwire: scram: expected AuthRequest, got 0x%02x", req.Kind)
	}
	serverFirstRaw, err := unwrapScramServerFirst(req.Payload)
	if err != nil {
		return err
	}
	sf, err := ParseServerFirst(serverFirstRaw)
	if err != nil {
		return err
	}
	final, am, err := sess.BuildClientFinal(sf)
	if err != nil {
		return err
	}
	finalBody, _ := json.Marshal(map[string]any{"client_final": final})
	if err := c.writeFrame(NewFrame(KindAuthResponse, c.nextCorr(), finalBody)); err != nil {
		return fmt.Errorf("redwire: scram: write client-final: %w", err)
	}
	ok, err := c.readFrame()
	if err != nil {
		return fmt.Errorf("redwire: scram: read auth-ok: %w", err)
	}
	switch ok.Kind {
	case KindAuthOk:
		if v := extractServerSignature(ok.Payload); v != nil {
			if !VerifyServerSignature([]byte(password), sf.Salt, sf.Iter, am, v) {
				return errors.New("redwire: scram: server signature did not verify")
			}
		}
		c.applyAuthOk(ok.Payload)
		return nil
	case KindAuthFail:
		return fmt.Errorf("redwire: scram refused: %s", parseReason(ok.Payload))
	}
	return fmt.Errorf("redwire: scram: expected AuthOk, got 0x%02x", ok.Kind)
}

func unwrapScramServerFirst(payload []byte) ([]byte, error) {
	var asObj map[string]any
	if err := json.Unmarshal(payload, &asObj); err == nil {
		if s, ok := asObj["server_first"].(string); ok {
			return []byte(s), nil
		}
	}
	return payload, nil
}

func extractServerSignature(payload []byte) []byte {
	var obj map[string]any
	if err := json.Unmarshal(payload, &obj); err != nil {
		return nil
	}
	for _, key := range []string{"v", "server_signature"} {
		if v, ok := obj[key].(string); ok {
			if dec, err := DecodeBase64Std(v); err == nil {
				return dec
			}
			if dec, err := decodeHex(v); err == nil {
				return dec
			}
		}
	}
	return nil
}

func decodeHex(s string) ([]byte, error) {
	if len(s)%2 != 0 {
		return nil, errors.New("hex length odd")
	}
	out := make([]byte, len(s)/2)
	for i := 0; i < len(out); i++ {
		hi, err := hexNibble(s[2*i])
		if err != nil {
			return nil, err
		}
		lo, err := hexNibble(s[2*i+1])
		if err != nil {
			return nil, err
		}
		out[i] = (hi << 4) | lo
	}
	return out, nil
}

func hexNibble(b byte) (byte, error) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', nil
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, nil
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, nil
	}
	return 0, errors.New("bad hex char")
}

func (c *Conn) applyAuthOk(payload []byte) {
	var obj map[string]any
	if err := json.Unmarshal(payload, &obj); err != nil {
		return
	}
	if s, ok := obj["session_id"].(string); ok {
		c.sessionID = s
	} else if s, ok := obj["sub"].(string); ok {
		c.sessionID = s
	}
	if s, ok := obj["username"].(string); ok {
		c.username = s
	}
	if s, ok := obj["role"].(string); ok {
		c.role = s
	}
	if f, ok := obj["features"].(float64); ok {
		c.features = uint32(f)
	}
}

func authMethodsForCreds(m AuthMethod) []string {
	switch m {
	case AuthBearer:
		return []string{"bearer"}
	case AuthScram:
		return []string{"scram-sha-256"}
	case AuthOAuthJWT:
		return []string{"oauth-jwt"}
	default:
		return []string{"anonymous", "bearer"}
	}
}

func parseFeatures(payload []byte) uint32 {
	var obj map[string]any
	if err := json.Unmarshal(payload, &obj); err != nil {
		return 0
	}
	if f, ok := obj["features"].(float64); ok {
		return uint32(f)
	}
	return 0
}

func parseChosenAuth(payload []byte) (string, error) {
	var obj map[string]any
	if err := json.Unmarshal(payload, &obj); err != nil {
		return "", fmt.Errorf("redwire: decode hello-ack: %w", err)
	}
	if s, ok := obj["auth"].(string); ok {
		return s, nil
	}
	return "", errors.New("redwire: hello-ack missing 'auth' field")
}

func parseReason(payload []byte) string {
	var obj map[string]any
	if err := json.Unmarshal(payload, &obj); err == nil {
		if s, ok := obj["reason"].(string); ok {
			return s
		}
	}
	if len(payload) > 0 {
		return string(payload)
	}
	return "(no reason)"
}

func (c *Conn) Topology(ctx context.Context, protocol string) (data []byte, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return nil, errors.New("redwire: connection closed")
	}
	if c.features&contract.TopologyFeature == 0 {
		return nil, nil
	}
	cleanup := c.applyDeadline(ctx)
	defer cleanup()
	defer func() {
		if err != nil {
			c.closed.Store(true)
			_ = c.raw.Close()
		}
	}()
	request := NewFrame(MessageKind(contract.TopologyKind), c.nextCorr(), []byte(protocol))
	if err = c.writeFrame(request); err != nil {
		return nil, err
	}
	reply, err := c.readFrame()
	if err != nil {
		return nil, err
	}
	if reply.CorrelationID != request.CorrelationID || reply.Kind != KindResult {
		return nil, errors.New("invalid topology reply")
	}
	return reply.Payload, nil
}

func (c *Conn) Query(ctx context.Context, sql string, params ...any) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return nil, errors.New("redwire: connection closed")
	}
	cleanup := c.applyDeadline(ctx)
	defer cleanup()

	var frame *Frame
	if len(params) == 0 && !c.SupportsParams() {
		frame = NewFrame(KindQuery, c.nextCorr(), []byte(sql))
	} else {
		if !c.SupportsParams() {
			return nil, ErrParamsUnsupported
		}
		payload, err := EncodeQueryWithParams(sql, params)
		if err != nil {
			return nil, err
		}
		frame = NewFrame(KindQueryWithParams, c.nextCorr(), payload)
	}
	if err := c.writeFrame(frame); err != nil {
		return nil, err
	}
	resp, err := c.readFrame()
	if err != nil {
		return nil, err
	}
	switch resp.Kind {
	case KindResult:
		return resp.Payload, nil
	case KindMovedRedirect:
		return nil, parseMovedRedirect(resp.Payload)
	case KindError:
		return nil, parseEngineError("query", resp.Payload)
	}
	return nil, fmt.Errorf("redwire: query: unexpected kind 0x%02x", resp.Kind)
}

var ErrParamsUnsupported = errors.New(
	"redwire: server did not advertise FEATURE_PARAMS — upgrade the server " +
		"to one that supports parameterized queries",
)

func (c *Conn) Insert(ctx context.Context, collection string, payload any) error {
	body, err := json.Marshal(map[string]any{
		"collection": collection,
		"payload":    payload,
	})
	if err != nil {
		return fmt.Errorf("redwire: encode insert: %w", err)
	}
	_, err = c.bulkInsertJSON(ctx, body)
	return err
}

func (c *Conn) TypedInsert(
	ctx context.Context,
	collection string,
	fields []Field,
) (*BulkInsertResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return nil, errors.New("redwire: connection closed")
	}
	if !c.SupportsTypedMutations() {
		return nil, ErrTypedMutationsUnsupported
	}
	payload, err := EncodeTypedInsert(collection, fields)
	if err != nil {
		return nil, err
	}
	cleanup := c.applyDeadline(ctx)
	defer cleanup()
	request := NewFrame(KindTypedInsert, c.nextCorr(), payload)
	if err := c.writeFrame(request); err != nil {
		return nil, err
	}
	resp, err := c.readFrame()
	if err != nil {
		return nil, err
	}
	if resp.CorrelationID != request.CorrelationID {
		return nil, errors.New("redwire: typed insert: mismatched correlation id")
	}
	switch resp.Kind {
	case KindBulkOk:
		result, err := parseBulkInsertResult(resp.Payload)
		if err != nil {
			return nil, fmt.Errorf("redwire: decode typed insert result: %w", err)
		}
		if result.Affected != 1 || len(result.IDs) != 1 {
			return nil, errors.New("redwire: typed insert: invalid BulkOk response")
		}
		return result, nil
	case KindMovedRedirect:
		return nil, parseMovedRedirect(resp.Payload)
	case KindError:
		return nil, parseEngineError("typed insert", resp.Payload)
	default:
		return nil, fmt.Errorf("redwire: typed insert: unexpected kind 0x%02x", resp.Kind)
	}
}

func (c *Conn) BulkInsert(ctx context.Context, collection string, rows []any) (*BulkInsertResult, error) {
	body, err := json.Marshal(map[string]any{
		"collection": collection,
		"payloads":   rows,
	})
	if err != nil {
		return nil, fmt.Errorf("redwire: encode bulk_insert: %w", err)
	}
	return c.bulkInsertJSON(ctx, body)
}

func (c *Conn) bulkInsertJSON(ctx context.Context, body []byte) (*BulkInsertResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return nil, errors.New("redwire: connection closed")
	}
	cleanup := c.applyDeadline(ctx)
	defer cleanup()
	if err := c.writeFrame(NewFrame(KindBulkInsert, c.nextCorr(), body)); err != nil {
		return nil, err
	}
	resp, err := c.readFrame()
	if err != nil {
		return nil, err
	}
	switch resp.Kind {
	case KindBulkOk:
		result, err := parseBulkInsertResult(resp.Payload)
		if err != nil {
			return nil, fmt.Errorf("redwire: decode bulk_ok: %w", err)
		}
		return result, nil
	case KindMovedRedirect:
		return nil, parseMovedRedirect(resp.Payload)
	case KindError:
		return nil, parseEngineError("bulk_insert", resp.Payload)
	}
	return nil, fmt.Errorf("redwire: bulk_insert: unexpected kind 0x%02x", resp.Kind)
}

func parseBulkInsertResult(payload []byte) (*BulkInsertResult, error) {
	if len(payload) == 0 {
		return &BulkInsertResult{}, nil
	}
	var obj map[string]any
	if err := json.Unmarshal(payload, &obj); err != nil {
		return nil, err
	}
	result := &BulkInsertResult{}
	switch v := obj["affected"].(type) {
	case float64:
		result.Affected = uint64(v)
	case json.Number:
		n, _ := v.Int64()
		result.Affected = uint64(n)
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
			}
		}
	}
	return result, nil
}

func (c *Conn) Get(ctx context.Context, collection, id string) ([]byte, error) {
	body, _ := json.Marshal(map[string]any{
		"collection": collection,
		"id":         id,
	})
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return nil, errors.New("redwire: connection closed")
	}
	cleanup := c.applyDeadline(ctx)
	defer cleanup()
	if err := c.writeFrame(NewFrame(KindGet, c.nextCorr(), body)); err != nil {
		return nil, err
	}
	resp, err := c.readFrame()
	if err != nil {
		return nil, err
	}
	switch resp.Kind {
	case KindResult:
		return resp.Payload, nil
	case KindMovedRedirect:
		return nil, parseMovedRedirect(resp.Payload)
	case KindError:
		return nil, parseEngineError("get", resp.Payload)
	}
	return nil, fmt.Errorf("redwire: get: unexpected kind 0x%02x", resp.Kind)
}

func (c *Conn) Delete(ctx context.Context, collection, id string) error {
	body, _ := json.Marshal(map[string]any{
		"collection": collection,
		"id":         id,
	})
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return errors.New("redwire: connection closed")
	}
	cleanup := c.applyDeadline(ctx)
	defer cleanup()
	if err := c.writeFrame(NewFrame(KindDelete, c.nextCorr(), body)); err != nil {
		return err
	}
	resp, err := c.readFrame()
	if err != nil {
		return err
	}
	switch resp.Kind {
	case KindDeleteOk:
		return nil
	case KindMovedRedirect:
		return parseMovedRedirect(resp.Payload)
	case KindError:
		return parseEngineError("delete", resp.Payload)
	}
	return fmt.Errorf("redwire: delete: unexpected kind 0x%02x", resp.Kind)
}

func (c *Conn) Ping(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return errors.New("redwire: connection closed")
	}
	cleanup := c.applyDeadline(ctx)
	defer cleanup()
	if err := c.writeFrame(NewFrame(KindPing, c.nextCorr(), nil)); err != nil {
		return err
	}
	resp, err := c.readFrame()
	if err != nil {
		return err
	}
	if resp.Kind != KindPong {
		return fmt.Errorf("redwire: ping: expected Pong, got 0x%02x", resp.Kind)
	}
	return nil
}

func (c *Conn) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_ = c.writeFrame(NewFrame(KindBye, c.nextCorr(), nil))
	return c.raw.Close()
}
