package redwire

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"
)

func TestQuery_WithParams_RoundTrip(t *testing.T) {
	srv, cli := newFakeServerPair(t)
	defer srv.close()

	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		srv.consumeMagic()
		hello := srv.readFrame()
		ack, _ := json.Marshal(map[string]any{
			"auth":     "anonymous",
			"features": float64(FeatureParams),
		})
		srv.writeFrame(NewFrame(KindHelloAck, hello.CorrelationID, ack))
		_ = srv.readFrame()
		ok, _ := json.Marshal(map[string]any{
			"session_id": "sess",
			"features":   float64(FeatureParams),
		})
		srv.writeFrame(NewFrame(KindAuthOk, 1, ok))

		q := srv.readFrame()
		if q.Kind != KindQueryWithParams {
			t.Errorf("expected QueryWithParams (0x28), got 0x%02x", q.Kind)
		}
		payload := q.Payload
		if len(payload) < 8 {
			t.Errorf("payload too short: %d", len(payload))
		}
		sqlLen := binary.LittleEndian.Uint32(payload[0:4])
		if string(payload[4:4+sqlLen]) != "SELECT $1, $2, $3, $4" {
			t.Errorf("sql mismatch: %q", payload[4:4+sqlLen])
		}
		paramCount := binary.LittleEndian.Uint32(payload[4+sqlLen : 4+sqlLen+4])
		if paramCount != 4 {
			t.Errorf("param_count: %d", paramCount)
		}
		srv.writeFrame(NewFrame(KindResult, q.CorrelationID,
			[]byte(`{"records":[]}`)))
	}()

	c, err := connectViaPipe(t, cli, ConnOptions{Auth: AuthCreds{Method: AuthAnonymous}})
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	if !c.SupportsParams() {
		t.Fatal("client should see FeatureParams advertised")
	}
	body, err := c.Query(context.Background(), "SELECT $1, $2, $3, $4",
		int64(42), "alice", nil, []float32{1, 2, 3})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if string(body) != `{"records":[]}` {
		t.Errorf("body: %q", body)
	}
}

func TestQuery_WithParams_UnsupportedServer(t *testing.T) {
	srv, cli := newFakeServerPair(t)
	defer srv.close()

	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		srv.consumeMagic()
		hello := srv.readFrame()
		ack, _ := json.Marshal(map[string]any{"auth": "anonymous"})
		srv.writeFrame(NewFrame(KindHelloAck, hello.CorrelationID, ack))
		_ = srv.readFrame()
		ok, _ := json.Marshal(map[string]any{"session_id": "s"})
		srv.writeFrame(NewFrame(KindAuthOk, 1, ok))
	}()

	c, err := connectViaPipe(t, cli, ConnOptions{Auth: AuthCreds{Method: AuthAnonymous}})
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	if c.SupportsParams() {
		t.Fatal("client must not see FeatureParams")
	}
	_, err = c.Query(context.Background(), "SELECT $1", int64(1))
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "FEATURE_PARAMS") {
		t.Errorf("expected FEATURE_PARAMS in error, got %v", err)
	}
}

func TestQuery_NoParams_RequestsFullEnvelope(t *testing.T) {
	srv, cli := newFakeServerPair(t)
	defer srv.close()

	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		srv.consumeMagic()
		hello := srv.readFrame()
		ack, _ := json.Marshal(map[string]any{
			"auth":     "anonymous",
			"features": float64(FeatureParams),
		})
		srv.writeFrame(NewFrame(KindHelloAck, hello.CorrelationID, ack))
		_ = srv.readFrame()
		ok, _ := json.Marshal(map[string]any{"session_id": "s"})
		srv.writeFrame(NewFrame(KindAuthOk, 1, ok))

		q := srv.readFrame()
		if q.Kind != KindQueryWithParams {
			t.Errorf("expected KindQueryWithParams (0x28), got 0x%02x", q.Kind)
		}
		expected, err := EncodeQueryWithParams("SELECT 1", nil)
		if err != nil || string(q.Payload) != string(expected) {
			t.Errorf("unexpected zero-parameter payload: %x", q.Payload)
		}
		srv.writeFrame(NewFrame(KindResult, q.CorrelationID, []byte("{}")))
	}()

	c, err := connectViaPipe(t, cli, ConnOptions{Auth: AuthCreds{Method: AuthAnonymous}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Query(context.Background(), "SELECT 1"); err != nil {
		t.Fatalf("query: %v", err)
	}
}
