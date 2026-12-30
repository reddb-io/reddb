package httpx

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

type Options struct {
	BaseURL string
	Token   string
	Timeout time.Duration
	RootCAs *x509.CertPool
	Certificates []tls.Certificate
	InsecureSkipVerify bool
	UserAgent string
	ReadOnly bool
}

type Client struct {
	base      string
	token     string
	httpc     *http.Client
	userAgent string
	readOnly  bool
}

type ResponseError struct {
	Status     int
	Code       string
	Message    string
	RetryAfter time.Duration
	Body       any
}

func (e *ResponseError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("httpx: %d %s: %s", e.Status, e.Code, e.Message)
	}
	return fmt.Sprintf("httpx: %d: %s", e.Status, e.Message)
}

func NewClient(opts Options) (*Client, error) {
	if opts.BaseURL == "" {
		return nil, fmt.Errorf("httpx: BaseURL required")
	}
	timeout := opts.Timeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	tlsConfig := &tls.Config{
		RootCAs:            opts.RootCAs,
		Certificates:       opts.Certificates,
		InsecureSkipVerify: opts.InsecureSkipVerify,
	}
	transport := &http.Transport{
		TLSClientConfig: tlsConfig,
		ForceAttemptHTTP2: true,
	}
	ua := opts.UserAgent
	if ua == "" {
		ua = "reddb-go/0.1"
	}
	return &Client{
		base:      trimTrailingSlash(opts.BaseURL),
		token:     opts.Token,
		httpc:     &http.Client{Transport: transport, Timeout: timeout},
		userAgent: ua,
		readOnly:  opts.ReadOnly,
	}, nil
}

func (c *Client) SetToken(t string) { c.token = t }

func (c *Client) Token() string { return c.token }

type LoginResult struct {
	Token string         `json:"token"`
	Body  map[string]any `json:"-"`
}

func (c *Client) Login(ctx context.Context, username, password string) (*LoginResult, error) {
	body, _ := json.Marshal(map[string]any{
		"username": username,
		"password": password,
	})
	resp, err := c.do(ctx, http.MethodPost, "/auth/login", body)
	if err != nil {
		return nil, err
	}
	parsed, err := parseEnvelope(resp)
	if err != nil {
		return nil, err
	}
	out := &LoginResult{}
	if obj, ok := parsed.(map[string]any); ok {
		if t, ok := obj["token"].(string); ok {
			out.Token = t
			c.token = t
		}
		out.Body = obj
	}
	return out, nil
}

func (c *Client) Health(ctx context.Context) (any, error) {
	for _, path := range []string{"/admin/health", "/health"} {
		resp, err := c.do(ctx, http.MethodGet, path, nil)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusNotFound {
			_ = resp.Body.Close()
			continue
		}
		return parseEnvelope(resp)
	}
	return nil, fmt.Errorf("httpx: no health endpoint responded")
}

func (c *Client) Query(ctx context.Context, sql string, params ...any) (any, error) {
	req := map[string]any{"query": sql}
	if len(params) > 0 {
		converted := make([]any, len(params))
		for i, p := range params {
			v, err := paramToJSON(p)
			if err != nil {
				return nil, fmt.Errorf("httpx: param[%d]: %w", i, err)
			}
			converted[i] = v
		}
		req["params"] = converted
	}
	body, _ := json.Marshal(req)
	resp, err := c.do(ctx, http.MethodPost, "/query", body)
	if err != nil {
		return nil, err
	}
	return parseEnvelope(resp)
}

func (c *Client) Insert(ctx context.Context, collection string, payload any) (any, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("httpx: encode insert: %w", err)
	}
	resp, err := c.do(ctx, http.MethodPost,
		fmt.Sprintf("/collections/%s/rows", url.PathEscape(collection)),
		body)
	if err != nil {
		return nil, err
	}
	return parseEnvelope(resp)
}

func (c *Client) BulkInsert(ctx context.Context, collection string, payloads []any) (any, error) {
	body, err := json.Marshal(map[string]any{"rows": payloads})
	if err != nil {
		return nil, fmt.Errorf("httpx: encode bulk_insert: %w", err)
	}
	resp, err := c.do(ctx, http.MethodPost,
		fmt.Sprintf("/collections/%s/bulk/rows", url.PathEscape(collection)),
		body)
	if err != nil {
		return nil, err
	}
	return parseEnvelope(resp)
}

func (c *Client) Scan(ctx context.Context, params map[string]any) (any, error) {
	body, err := json.Marshal(params)
	if err != nil {
		return nil, fmt.Errorf("httpx: encode scan: %w", err)
	}
	resp, err := c.do(ctx, http.MethodPost, "/scan", body)
	if err != nil {
		return nil, err
	}
	return parseEnvelope(resp)
}

func (c *Client) Get(ctx context.Context, collection, id string) (any, error) {
	resp, err := c.do(ctx, http.MethodGet,
		fmt.Sprintf("/collections/%s/%s",
			url.PathEscape(collection), url.PathEscape(id)),
		nil)
	if err != nil {
		return nil, err
	}
	return parseEnvelope(resp)
}

func (c *Client) Delete(ctx context.Context, collection, id string) (any, error) {
	resp, err := c.do(ctx, http.MethodDelete,
		fmt.Sprintf("/collections/%s/%s",
			url.PathEscape(collection), url.PathEscape(id)),
		nil)
	if err != nil {
		return nil, err
	}
	return parseEnvelope(resp)
}

func (c *Client) Close() error {
	c.httpc.CloseIdleConnections()
	return nil
}

func (c *Client) Topology(ctx context.Context, protocol string) (any, error) {
	response, err := c.do(ctx, "GET", "/v1/topology?transport="+url.QueryEscape(protocol), nil)
	if err != nil {
		return nil, err
	}
	return parseEnvelope(response)
}

func (c *Client) ClusterTopology(ctx context.Context) (map[string]any, error) {
	response, err := c.do(ctx, http.MethodGet, "/cluster/topology", nil)
	if err != nil {
		return nil, err
	}
	if response.StatusCode == http.StatusNotFound {
		_ = response.Body.Close()
		return nil, nil
	}
	parsed, err := parseEnvelope(response)
	if err != nil {
		return nil, err
	}
	obj, _ := parsed.(map[string]any)
	return obj, nil
}

func (c *Client) do(ctx context.Context, method, path string, body []byte) (*http.Response, error) {
	url := c.base + path
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return nil, fmt.Errorf("httpx: build request: %w", err)
	}
	if body != nil {
		req.Header.Set("content-type", "application/json")
	}
	req.Header.Set("user-agent", c.userAgent)
	if c.token != "" {
		req.Header.Set("authorization", "Bearer "+c.token)
	}
	if c.readOnly {
		req.Header.Set("x-reddb-read-only", "true")
	}
	resp, err := c.httpc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("httpx: %s %s: %w", method, path, err)
	}
	return resp, nil
}

func parseEnvelope(resp *http.Response) (any, error) {
	defer resp.Body.Close()
	bs, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("httpx: read body: %w", err)
	}
	var body any
	if len(bs) > 0 {
		dec := json.NewDecoder(bytes.NewReader(bs))
		dec.UseNumber()
		if err := dec.Decode(&body); err != nil {
			body = string(bs)
		} else {
			body, err = normalizeExactJSONValue(body)
			if err != nil {
				return nil, err
			}
		}
	}
	if resp.StatusCode >= 400 {
		msg := fmt.Sprintf("status %d", resp.StatusCode)
		code := ""
		if obj, ok := body.(map[string]any); ok {
			if s, ok := obj["error_code"].(string); ok {
				code = s
			}
			if detail, ok := obj["detail"].(string); ok {
				msg = detail
			} else if s, ok := obj["error"].(string); ok {
				msg = s
			} else if nested, ok := obj["error"].(map[string]any); ok {
				if code == "" {
					code, _ = nested["code"].(string)
				}
				if nestedMessage, ok := nested["message"].(string); ok {
					msg = nestedMessage
				}
			} else if s, ok := obj["message"].(string); ok {
				msg = s
			}
		} else if s, ok := body.(string); ok {
			msg = s
		}
		return nil, &ResponseError{
			Status:     resp.StatusCode,
			Code:       code,
			Message:    msg,
			RetryAfter: retryAfterDuration(resp),
			Body:       body,
		}
	}
	if obj, ok := body.(map[string]any); ok {
		if okVal, present := obj["ok"]; present {
			if b, _ := okVal.(bool); !b {
				msg, _ := obj["error"].(string)
				if msg == "" {
					msg = "server returned ok=false"
				}
				return nil, fmt.Errorf("httpx: %s", msg)
			}
			if r, present := obj["result"]; present {
				return r, nil
			}
		}
	}
	return body, nil
}

func retryAfterDuration(resp *http.Response) time.Duration {
	seconds, err := strconv.ParseUint(resp.Header.Get("Retry-After"), 10, 64)
	if err != nil {
		return 0
	}
	maxSeconds := uint64((1<<63 - 1) / int64(time.Second))
	if seconds > maxSeconds {
		return time.Duration(1<<63 - 1)
	}
	return time.Duration(seconds) * time.Second
}

func normalizeExactJSONValue(value any) (any, error) {
	switch v := value.(type) {
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			normalized, err := normalizeExactJSONValue(item)
			if err != nil {
				return nil, err
			}
			out[i] = normalized
		}
		return out, nil
	case map[string]any:
		if len(v) == 1 {
			if raw, ok := v["$int"].(string); ok {
				n, err := strconv.ParseInt(raw, 10, 64)
				if err != nil {
					return nil, err
				}
				return n, nil
			}
			if raw, ok := v["$uint"].(string); ok {
				n, err := strconv.ParseUint(raw, 10, 64)
				if err != nil {
					return nil, err
				}
				return n, nil
			}
			if raw, ok := v["$decimal"].(string); ok {
				return raw, nil
			}
			if _, ok := v["$number"]; ok {
				return nil, fmt.Errorf("httpx: superseded exact-number envelope")
			}
			if _, ok := v["$decimalText"]; ok {
				return nil, fmt.Errorf("httpx: superseded exact-number envelope")
			}
		}
		out := make(map[string]any, len(v))
		for key, item := range v {
			normalized, err := normalizeExactJSONValue(item)
			if err != nil {
				return nil, err
			}
			out[key] = normalized
		}
		return out, nil
	}
	return value, nil
}

func trimTrailingSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}
