package redwire

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeServer struct {
	t           *testing.T
	server      net.Conn
	wg          sync.WaitGroup
	expectMagic bool
}

func newFakeServerPair(t *testing.T) (*fakeServer, net.Conn) {
	t.Helper()
	clientSide, serverSide := net.Pipe()
	return &fakeServer{t: t, server: serverSide, expectMagic: true}, clientSide
}

func (s *fakeServer) close() {
	_ = s.server.Close()
	s.wg.Wait()
}

func (s *fakeServer) consumeMagic() {
	s.t.Helper()
	if !s.expectMagic {
		return
	}
	var magic [2]byte
	if _, err := io.ReadFull(s.server, magic[:]); err != nil {
		s.t.Fatalf("server read magic: %v", err)
	}
	if magic[0] != Magic || magic[1] != SupportedVersion {
		s.t.Fatalf("bad magic %x", magic)
	}
}

func (s *fakeServer) readFrame() *Frame {
	s.t.Helper()
	var header [FrameHeaderSize]byte
	if _, err := io.ReadFull(s.server, header[:]); err != nil {
		s.t.Fatalf("server read header: %v", err)
	}
	length := binary.LittleEndian.Uint32(header[0:4])
	buf := make([]byte, length)
	copy(buf[:FrameHeaderSize], header[:])
	if length > FrameHeaderSize {
		if _, err := io.ReadFull(s.server, buf[FrameHeaderSize:]); err != nil {
			s.t.Fatalf("server read body: %v", err)
		}
	}
	f, _, err := DecodeFrame(buf)
	if err != nil {
		s.t.Fatalf("server decode: %v", err)
	}
	return f
}

func (s *fakeServer) writeFrame(f *Frame) {
	s.t.Helper()
	enc, err := EncodeFrame(f)
	if err != nil {
		s.t.Fatalf("server encode: %v", err)
	}
	if _, err := s.server.Write(enc); err != nil {
		s.t.Fatalf("server write: %v", err)
	}
}

func connectViaPipe(t *testing.T, clientSide net.Conn, opts ConnOptions) (*Conn, error) {
	t.Helper()
	c := &Conn{raw: clientSide}
	c.corr.Store(0)
	if err := c.handshake(opts); err != nil {
		_ = clientSide.Close()
		return nil, err
	}
	return c, nil
}

func TestHandshake_AnonymousHappyPath(t *testing.T) {
	srv, cli := newFakeServerPair(t)
	defer srv.close()

	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		srv.consumeMagic()
		hello := srv.readFrame()
		if hello.Kind != KindHello {
			t.Errorf("expected Hello, got 0x%02x", hello.Kind)
			return
		}
		ackBody, _ := json.Marshal(map[string]any{
			"version":  1,
			"auth":     "anonymous",
			"features": 0,
			"server":   "reddb-test/0.0",
		})
		srv.writeFrame(NewFrame(KindHelloAck, hello.CorrelationID, ackBody))

		authResp := srv.readFrame()
		if authResp.Kind != KindAuthResponse {
			t.Errorf("expected AuthResponse, got 0x%02x", authResp.Kind)
			return
		}
		okBody, _ := json.Marshal(map[string]any{
			"session_id": "sess-1",
			"username":   "anonymous",
			"role":       "read",
			"features":   0,
		})
		srv.writeFrame(NewFrame(KindAuthOk, authResp.CorrelationID, okBody))
	}()

	c, err := connectViaPipe(t, cli, ConnOptions{
		Host: "test", Port: 0,
		Auth:       AuthCreds{Method: AuthAnonymous},
		ClientName: "reddb-go-test",
	})
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	if c.SessionID() != "sess-1" {
		t.Errorf("session id = %q", c.SessionID())
	}
	if c.Username() != "anonymous" {
		t.Errorf("username = %q", c.Username())
	}
}

func TestHandshake_BearerHappyPath(t *testing.T) {
	srv, cli := newFakeServerPair(t)
	defer srv.close()

	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		srv.consumeMagic()
		hello := srv.readFrame()
		if hello.Kind != KindHello {
			t.Errorf("expected Hello")
			return
		}
		ackBody, _ := json.Marshal(map[string]any{"auth": "bearer"})
		srv.writeFrame(NewFrame(KindHelloAck, hello.CorrelationID, ackBody))

		authResp := srv.readFrame()
		var body map[string]any
		_ = json.Unmarshal(authResp.Payload, &body)
		if body["token"] != "tok-xyz" {
			t.Errorf("expected token tok-xyz, got %v", body["token"])
		}
		okBody, _ := json.Marshal(map[string]any{"session_id": "s2", "role": "write"})
		srv.writeFrame(NewFrame(KindAuthOk, authResp.CorrelationID, okBody))
	}()

	c, err := connectViaPipe(t, cli, ConnOptions{
		Auth: AuthCreds{Method: AuthBearer, Token: "tok-xyz"},
	})
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	if c.SessionID() != "s2" || c.Role() != "write" {
		t.Errorf("session=%s role=%s", c.SessionID(), c.Role())
	}
}

func TestHandshake_AuthFailAtHelloAck(t *testing.T) {
	srv, cli := newFakeServerPair(t)
	defer srv.close()

	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		srv.consumeMagic()
		_ = srv.readFrame()
		body, _ := json.Marshal(map[string]any{"reason": "no compatible auth method"})
		srv.writeFrame(NewFrame(KindAuthFail, 1, body))
	}()

	_, err := connectViaPipe(t, cli, ConnOptions{
		Auth: AuthCreds{Method: AuthAnonymous},
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "no compatible auth method") {
		t.Errorf("error did not include reason: %v", err)
	}
}

func TestHandshake_AuthFailAtAuthOk(t *testing.T) {
	srv, cli := newFakeServerPair(t)
	defer srv.close()

	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		srv.consumeMagic()
		hello := srv.readFrame()
		ackBody, _ := json.Marshal(map[string]any{"auth": "bearer"})
		srv.writeFrame(NewFrame(KindHelloAck, hello.CorrelationID, ackBody))
		_ = srv.readFrame()
		failBody, _ := json.Marshal(map[string]any{"reason": "bad token"})
		srv.writeFrame(NewFrame(KindAuthFail, 2, failBody))
	}()

	_, err := connectViaPipe(t, cli, ConnOptions{
		Auth: AuthCreds{Method: AuthBearer, Token: "bogus"},
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "bad token") {
		t.Errorf("missing reason: %v", err)
	}
}

func TestHandshake_MalformedHelloAck(t *testing.T) {
	srv, cli := newFakeServerPair(t)
	defer srv.close()

	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		srv.consumeMagic()
		hello := srv.readFrame()
		srv.writeFrame(NewFrame(KindHelloAck, hello.CorrelationID, []byte("not json")))
	}()

	_, err := connectViaPipe(t, cli, ConnOptions{Auth: AuthCreds{Method: AuthAnonymous}})
	if err == nil {
		t.Fatal("expected error on malformed HelloAck")
	}
}

func TestHandshake_UnexpectedKindInsteadOfHelloAck(t *testing.T) {
	srv, cli := newFakeServerPair(t)
	defer srv.close()

	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		srv.consumeMagic()
		_ = srv.readFrame()
		srv.writeFrame(NewFrame(KindPong, 1, nil))
	}()

	_, err := connectViaPipe(t, cli, ConnOptions{Auth: AuthCreds{Method: AuthAnonymous}})
	if err == nil {
		t.Fatal("expected error on bad kind")
	}
	if !strings.Contains(err.Error(), "expected HelloAck") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestHandshake_ServerPicksBearerButNoToken(t *testing.T) {
	srv, cli := newFakeServerPair(t)
	defer srv.close()

	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		srv.consumeMagic()
		hello := srv.readFrame()
		ackBody, _ := json.Marshal(map[string]any{"auth": "bearer"})
		srv.writeFrame(NewFrame(KindHelloAck, hello.CorrelationID, ackBody))
	}()

	_, err := connectViaPipe(t, cli, ConnOptions{
		Auth: AuthCreds{Method: AuthAnonymous},
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestHandshake_ScramHappyPath(t *testing.T) {
	srv, cli := newFakeServerPair(t)
	defer srv.close()

	salt := []byte("test-salt-bytes")
	iter := uint32(MinIter)
	password := []byte("hunter2")

	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		srv.consumeMagic()
		hello := srv.readFrame()
		ackBody, _ := json.Marshal(map[string]any{"auth": "scram-sha-256"})
		srv.writeFrame(NewFrame(KindHelloAck, hello.CorrelationID, ackBody))

		first := srv.readFrame()
		var firstObj map[string]any
		if err := json.Unmarshal(first.Payload, &firstObj); err != nil {
			t.Errorf("client-first JSON: %v", err)
			return
		}
		clientFirst, _ := firstObj["client_first"].(string)
		bare := strings.TrimPrefix(clientFirst, "n,,")
		var clientNonce string
		for _, part := range strings.Split(bare, ",") {
			if strings.HasPrefix(part, "r=") {
				clientNonce = part[2:]
			}
		}
		combined := clientNonce + "ServerNonceXX"
		serverFirst := []byte("r=" + combined + ",s=" + EncodeBase64Std(salt) + ",i=" + itoa(iter))
		srv.writeFrame(NewFrame(KindAuthRequest, first.CorrelationID, serverFirst))

		final := srv.readFrame()
		var finalObj map[string]any
		_ = json.Unmarshal(final.Payload, &finalObj)
		clientFinal, _ := finalObj["client_final"].(string)
		clientFinalNoProof := stripProof(clientFinal)
		am := AuthMessage(bare, string(serverFirst), clientFinalNoProof)

		salted := PBKDF2SHA256(password, salt, iter)
		clientKey := HMACSHA256(salted[:], []byte("Client Key"))
		storedKey := SHA256(clientKey[:])
		expected := HMACSHA256(storedKey[:], am)
		expectedProof := XOR(clientKey[:], expected[:])
		_ = expectedProof

		serverKey := HMACSHA256(salted[:], []byte("Server Key"))
		serverSig := HMACSHA256(serverKey[:], am)
		okBody, _ := json.Marshal(map[string]any{
			"session_id": "scram-sess",
			"username":   "alice",
			"role":       "write",
			"v":          EncodeBase64Std(serverSig[:]),
		})
		srv.writeFrame(NewFrame(KindAuthOk, final.CorrelationID, okBody))
	}()

	c, err := connectViaPipe(t, cli, ConnOptions{
		Auth: AuthCreds{Method: AuthScram, Username: "alice", Password: "hunter2"},
	})
	if err != nil {
		t.Fatalf("scram handshake: %v", err)
	}
	if c.SessionID() != "scram-sess" {
		t.Errorf("session id = %q", c.SessionID())
	}
}

func stripProof(s string) string {
	i := strings.Index(s, ",p=")
	if i < 0 {
		return s
	}
	return s[:i]
}

func itoa(u uint32) string {
	if u == 0 {
		return "0"
	}
	var buf [10]byte
	i := len(buf)
	for u > 0 {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
	}
	return string(buf[i:])
}

func TestQuery_RoundTrip(t *testing.T) {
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
		ok, _ := json.Marshal(map[string]any{"session_id": "s1"})
		srv.writeFrame(NewFrame(KindAuthOk, 1, ok))
		q := srv.readFrame()
		if q.Kind != KindQuery {
			t.Errorf("expected Query, got 0x%02x", q.Kind)
		}
		srv.writeFrame(NewFrame(KindResult, q.CorrelationID, []byte(`{"records":[]}`)))
	}()

	c, err := connectViaPipe(t, cli, ConnOptions{Auth: AuthCreds{Method: AuthAnonymous}})
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	body, err := c.Query(context.Background(), "SELECT 1")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if string(body) != `{"records":[]}` {
		t.Errorf("got %q", body)
	}
}

func TestQuery_ServerError(t *testing.T) {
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
		q := srv.readFrame()
		srv.writeFrame(NewFrame(KindError, q.CorrelationID, []byte("syntax error near 'BADSQL'")))
	}()

	c, err := connectViaPipe(t, cli, ConnOptions{Auth: AuthCreds{Method: AuthAnonymous}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Query(context.Background(), "BADSQL")
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "syntax error") {
		t.Errorf("got %v", err)
	}
}

func TestReadFrame_OnClosedPipe(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	_ = serverSide.Close()
	c := &Conn{raw: clientSide}
	_ = clientSide.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	_, err := c.readFrame()
	if err == nil {
		t.Fatal("expected error on closed pipe")
	}
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrClosedPipe) {
		t.Logf("got error: %v", err)
	}
	_ = clientSide.Close()
}
