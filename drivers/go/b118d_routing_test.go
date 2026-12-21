package reddb

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	contract "github.com/reddb-io/reddb-go/internal/routing"
	"github.com/reddb-io/reddb-go/redwire"
)

func TestB118dBlake3GoldenVectors(t *testing.T) {
	if HashSlotCount != 16384 {
		t.Fatalf("HashSlotCount=%d want 16384", HashSlotCount)
	}
	if len(HashSlotGoldenVectors) != 9 {
		t.Fatalf("golden vectors=%d want 9", len(HashSlotGoldenVectors))
	}
	for _, vec := range HashSlotGoldenVectors {
		got := HashShardKeyToSlot(vec.Key)
		if got != vec.Slot {
			t.Fatalf("key=%q slot=%d want %d", vec.Key, got, vec.Slot)
		}
		rk := HashShardKeyToRangeKey(vec.Key)
		if binary.BigEndian.Uint16(rk[:]) != vec.Slot {
			t.Fatalf("key=%q rangeKey=%x want %d", vec.Key, rk, vec.Slot)
		}
	}
}

func TestB118dOptionValidationAndTLSNoDowngrade(t *testing.T) {
	ctx := context.Background()
	if _, err := Connect(ctx, "http://127.0.0.1:5000?mode=bogus"); !IsCode(err, CodeInvalidArgument) {
		t.Fatalf("expected INVALID_ARGUMENT for bad mode, got %v", err)
	}
	if _, err := Connect(ctx, "http://127.0.0.1:5000?routing=bogus"); !IsCode(err, CodeInvalidArgument) {
		t.Fatalf("expected INVALID_ARGUMENT for bad routing, got %v", err)
	}
	if _, err := Connect(ctx, "http://127.0.0.1:5000?maxLagMs=-1"); !IsCode(err, CodeInvalidArgument) {
		t.Fatalf("expected INVALID_ARGUMENT for negative maxLagMs, got %v", err)
	}
	if _, err := Connect(ctx, "https://127.0.0.1:55555?clusterHttpSeed=http://127.0.0.1:5000"); !IsCode(err, CodeInvalidArgument) {
		t.Fatalf("expected INVALID_ARGUMENT for TLS downgrade clusterHttpSeed, got %v", err)
	}
}

func encodeTestTopologyV1(primary string, replicas []contract.Replica) []byte {
	writeStr := func(buf *[]byte, s string) {
		var l [4]byte
		binary.LittleEndian.PutUint32(l[:], uint32(len(s)))
		*buf = append(*buf, l[:]...)
		*buf = append(*buf, s...)
	}
	var body []byte
	body = append(body, make([]byte, 8)...) // epoch
	writeStr(&body, primary)
	writeStr(&body, "")
	var cnt [4]byte
	binary.LittleEndian.PutUint32(cnt[:], uint32(len(replicas)))
	body = append(body, cnt[:]...)
	for _, r := range replicas {
		writeStr(&body, r.Addr)
		writeStr(&body, r.Region)
		if r.Healthy {
			body = append(body, 1)
		} else {
			body = append(body, 0)
		}
		var lag [4]byte
		binary.LittleEndian.PutUint32(lag[:], r.LagMS)
		body = append(body, lag[:]...)
		body = append(body, make([]byte, 8)...) // lsn
	}
	for _, r := range replicas {
		if r.Rebootstrapping {
			body = append(body, 1)
		} else {
			body = append(body, 0)
		}
	}
	out := make([]byte, 5+len(body))
	out[0] = 1
	binary.LittleEndian.PutUint32(out[1:5], uint32(len(body)))
	copy(out[5:], body)
	return out
}

type mockRedWirePeer struct {
	ln       net.Listener
	label    string
	mu       sync.Mutex
	hellos   []map[string]any
	queries  []string
	topology func() []byte
	onQuery  func(sql string) (*redwire.Frame, bool)
}

func startMockRedWirePeer(t *testing.T, label string) *mockRedWirePeer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &mockRedWirePeer{ln: ln, label: label}
	go p.serve()
	t.Cleanup(func() { _ = ln.Close() })
	return p
}

func (p *mockRedWirePeer) redAddr() string  { return "red://" + p.ln.Addr().String() }
func (p *mockRedWirePeer) hostPort() string { return p.ln.Addr().String() }

func (p *mockRedWirePeer) queryCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.queries)
}

func (p *mockRedWirePeer) allHellosReadOnly() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.hellos) == 0 {
		return false
	}
	for _, h := range p.hellos {
		ro, _ := h["read_only"].(bool)
		feat, _ := h["features"].(float64)
		if !ro || (uint32(feat)&redwire.FeatureReadOnly) == 0 {
			return false
		}
	}
	return true
}

func (p *mockRedWirePeer) serve() {
	for {
		conn, err := p.ln.Accept()
		if err != nil {
			return
		}
		go p.handle(conn)
	}
}

func (p *mockRedWirePeer) handle(conn net.Conn) {
	defer conn.Close()
	var preamble [2]byte
	if _, err := io.ReadFull(conn, preamble[:]); err != nil {
		return
	}
	features := redwire.FeatureParams | contract.TopologyFeature | redwire.FeatureReadOnly
	for {
		var hdr [redwire.FrameHeaderSize]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return
		}
		length := binary.LittleEndian.Uint32(hdr[0:4])
		buf := make([]byte, length)
		copy(buf[:redwire.FrameHeaderSize], hdr[:])
		if length > redwire.FrameHeaderSize {
			if _, err := io.ReadFull(conn, buf[redwire.FrameHeaderSize:]); err != nil {
				return
			}
		}
		frame, _, err := redwire.DecodeFrame(buf)
		if err != nil {
			return
		}
		var reply *redwire.Frame
		switch frame.Kind {
		case redwire.KindBye:
			return
		case redwire.KindPing:
			reply = redwire.NewFrame(redwire.KindPong, frame.CorrelationID, nil)
		case redwire.KindHello:
			var obj map[string]any
			_ = json.Unmarshal(frame.Payload, &obj)
			p.mu.Lock()
			p.hellos = append(p.hellos, obj)
			p.mu.Unlock()
			ack, _ := json.Marshal(map[string]any{"auth": "anonymous", "features": features})
			reply = redwire.NewFrame(redwire.KindHelloAck, frame.CorrelationID, ack)
		case redwire.KindAuthResponse:
			okBody, _ := json.Marshal(map[string]any{"features": features})
			reply = redwire.NewFrame(redwire.KindAuthOk, frame.CorrelationID, okBody)
		case redwire.MessageKind(contract.TopologyKind):
			if p.topology != nil {
				reply = redwire.NewFrame(redwire.KindResult, frame.CorrelationID, p.topology())
			} else {
				reply = redwire.NewFrame(redwire.KindError, frame.CorrelationID, []byte("no topology"))
			}
		case redwire.KindQueryWithParams, redwire.KindQuery:
			sql := string(frame.Payload)
			if frame.Kind == redwire.KindQueryWithParams && len(frame.Payload) >= 4 {
				n := binary.LittleEndian.Uint32(frame.Payload[0:4])
				if int(4+n) <= len(frame.Payload) {
					sql = string(frame.Payload[4 : 4+n])
				}
			}
			p.mu.Lock()
			p.queries = append(p.queries, sql)
			p.mu.Unlock()
			if p.onQuery != nil {
				custom, drop := p.onQuery(sql)
				if drop {
					return
				}
				if custom != nil {
					custom.CorrelationID = frame.CorrelationID
					reply = custom
				}
			}
			if reply == nil {
				body, _ := json.Marshal(map[string]any{"peer": p.label})
				reply = redwire.NewFrame(redwire.KindResult, frame.CorrelationID, body)
			}
		}
		if reply != nil {
			enc, err := redwire.EncodeFrame(reply)
			if err != nil {
				return
			}
			if _, err := conn.Write(enc); err != nil {
				return
			}
		}
	}
}

func TestB118dRedWireReadOnlyAndStrictNoFallback(t *testing.T) {
	ctx := context.Background()
	primary := startMockRedWirePeer(t, "primary")
	replica := startMockRedWirePeer(t, "replica")

	var topoMu sync.Mutex
	replicaHealthy := true
	topoFn := func() []byte {
		topoMu.Lock()
		healthy := replicaHealthy
		topoMu.Unlock()
		return encodeTestTopologyV1(primary.redAddr(), []contract.Replica{
			{Endpoint: contract.Endpoint{Addr: replica.redAddr()}, Healthy: healthy, LagMS: 10},
		})
	}
	primary.topology = topoFn
	replica.topology = topoFn

	// 1. Healthy replica: Hello.read_only=true, SELECT -> replica, write -> CodeReadOnly
	conn, err := Connect(ctx, primary.redAddr()+"?mode=read-only&maxLagMs=50")
	if err != nil {
		t.Fatalf("connect read-only: %v", err)
	}
	defer conn.Close()
	if ConnectionModeOf(conn) != ModeReadOnly {
		t.Fatalf("mode=%q want read-only", ConnectionModeOf(conn))
	}
	if !primary.allHellosReadOnly() || !replica.allHellosReadOnly() {
		t.Fatalf("expected Hello.read_only=true + FeatureReadOnly on all peers")
	}
	body, err := conn.Query(ctx, "SELECT 1")
	if err != nil || !strings.Contains(string(body), `"replica"`) {
		t.Fatalf("expected replica response, got body=%s err=%v", body, err)
	}
	if primary.queryCount() != 0 {
		t.Fatalf("read-only SELECT touched primary (%d)", primary.queryCount())
	}
	if _, err := conn.Query(ctx, "INSERT INTO t VALUES (1)"); !IsCode(err, CodeReadOnly) {
		t.Fatalf("expected READ_ONLY on write, got %v", err)
	}

	// 2. Unhealthy replica + default allowPrimaryFallback=false fails closed!
	topoMu.Lock()
	replicaHealthy = false
	topoMu.Unlock()
	strictConn, err := Connect(ctx, primary.redAddr(), WithMode(ModeReadOnly))
	if err != nil {
		t.Fatalf("connect strict read-only: %v", err)
	}
	defer strictConn.Close()
	if _, err := strictConn.Query(ctx, "SELECT 1"); !IsCode(err, CodeReadOnly) {
		t.Fatalf("expected READ_ONLY with no eligible replica, got %v", err)
	}
	if primary.queryCount() != 0 {
		t.Fatalf("strict read-only fell back to primary (%d)", primary.queryCount())
	}

	// 3. Explicit WithAllowPrimaryFallback(true) permits primary read!
	fbConn, err := Connect(ctx, primary.redAddr(), WithMode(ModeReadOnly), WithAllowPrimaryFallback(true))
	if err != nil {
		t.Fatalf("connect fallback read-only: %v", err)
	}
	defer fbConn.Close()
	body, err = fbConn.Query(ctx, "SELECT 1")
	if err != nil || !strings.Contains(string(body), `"primary"`) {
		t.Fatalf("expected primary fallback response, got body=%s err=%v", body, err)
	}
}

func TestB118dHTTPSingleEndpointAndReadOnlyHeader(t *testing.T) {
	ctx := context.Background()
	peerHits := 0
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peerHits++
		w.Header().Set("content-type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"peer":"peer"}}`))
	}))
	defer peer.Close()

	topoHits := 0
	allReadOnlyHeaders := true
	seed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-reddb-read-only") != "true" {
			allReadOnlyHeaders = false
		}
		if strings.HasPrefix(r.URL.Path, "/v1/topology") {
			topoHits++
		}
		w.Header().Set("content-type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"peer":"seed"}}`))
	}))
	defer seed.Close()

	conn, err := Connect(ctx, seed.URL+"?mode=read-only&routing=single-endpoint")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close()
	if EffectiveRoutingModeOf(conn) != RoutingSingleEndpoint {
		t.Fatalf("routing=%q want single-endpoint", EffectiveRoutingModeOf(conn))
	}
	body, err := conn.Query(ctx, "SELECT 1")
	if err != nil || !strings.Contains(string(body), `"seed"`) {
		t.Fatalf("unexpected query result body=%s err=%v", body, err)
	}
	if peerHits != 0 || topoHits != 0 {
		t.Fatalf("single-endpoint dialed peer=%d or topology=%d", peerHits, topoHits)
	}
	if !allReadOnlyHeaders {
		t.Fatalf("expected X-RedDB-Read-Only: true on every HTTP request")
	}
}

func TestB118dShardedDirectMovedHotMirrorAndNoWriteRetry(t *testing.T) {
	ctx := context.Background()
	owner1 := startMockRedWirePeer(t, "owner1")
	owner2 := startMockRedWirePeer(t, "owner2")
	mirror2 := startMockRedWirePeer(t, "mirror2")

	var movedMu sync.Mutex
	movedOnce := false
	owner1.onQuery = func(sql string) (*redwire.Frame, bool) {
		if strings.Contains(sql, "DROP_WRITE") {
			return nil, true
		}
		if strings.Contains(sql, "TRIGGER_TX_MOVED") {
			payload, _ := json.Marshal(redwire.MovedRedirectError{
				Collection:     "orders",
				RangeID:        1,
				OwnerAddr:      owner2.hostPort(),
				OwnershipEpoch: 3,
				CatalogVersion: 3,
				Reason:         "transaction",
			})
			return redwire.NewFrame(redwire.KindMovedRedirect, 0, payload), false
		}
		if strings.Contains(sql, "TRIGGER_MOVED") {
			movedMu.Lock()
			already := movedOnce
			movedOnce = true
			movedMu.Unlock()
			if !already {
				payload, _ := json.Marshal(redwire.MovedRedirectError{
					Collection:     "orders",
					RangeID:        1,
					OwnerAddr:      owner2.hostPort(),
					OwnershipEpoch: 2,
					CatalogVersion: 2,
					Reason:         "moved to owner2",
				})
				return redwire.NewFrame(redwire.KindMovedRedirect, 0, payload), false
			}
		}
		return nil, false
	}

	clusterHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("content-type", "application/json")
		if r.URL.Path == "/cluster/topology" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"peers": []map[string]any{
					{"node_id": "n1", "redwire_addr": owner1.hostPort()},
					{"node_id": "n2", "redwire_addr": owner2.hostPort()},
					{"node_id": "m2", "redwire_addr": mirror2.hostPort()},
				},
				"ranges": []map[string]any{
					{
						"collection":          "orders",
						"range_id":            1,
						"slot_start":          0,
						"slot_end":            8192,
						"owner_id":            "n1",
						"owner_redwire_addr":  owner1.hostPort(),
						"hot_mirror_replicas": []string{},
						"ownership_epoch":     1,
						"catalog_version":     1,
					},
					{
						"collection":          "orders",
						"range_id":            2,
						"slot_start":          8192,
						"slot_end":            16384,
						"owner_id":            "n2",
						"owner_redwire_addr":  owner2.hostPort(),
						"hot_mirror_replicas": []string{"m2"},
						"ownership_epoch":     1,
						"catalog_version":     1,
					},
				},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer clusterHTTP.Close()

	// 1. RW direct: tenant-1 -> owner2, orders:1001 MOVED -> owner2, cached thereafter.
	rw, err := Connect(ctx, owner1.redAddr(), WithRouting(RoutingDirect), WithClusterHTTPSeed(clusterHTTP.URL))
	if err != nil {
		t.Fatalf("connect rw: %v", err)
	}
	defer rw.Close()
	body, err := QueryForKey(ctx, rw, "orders", []byte("tenant-1"), "SELECT 1")
	if err != nil || !strings.Contains(string(body), `"owner2"`) {
		t.Fatalf("tenant-1 routed to body=%s err=%v", body, err)
	}
	body, err = QueryForKey(ctx, rw, "orders", []byte("orders:1001"), "SELECT 'TRIGGER_MOVED'")
	if err != nil || !strings.Contains(string(body), `"owner2"`) {
		t.Fatalf("MOVED redirect failed: body=%s err=%v", body, err)
	}
	before := owner1.queryCount()
	body, err = QueryForKey(ctx, rw, "orders", []byte("orders:1001"), "SELECT 2")
	if err != nil || !strings.Contains(string(body), `"owner2"`) || owner1.queryCount() != before {
		t.Fatalf("RoutingCache did not retain MOVED owner: body=%s err=%v", body, err)
	}

	// 2. Dropped write must NEVER be auto-retried.
	rwDrop, err := Connect(ctx, owner1.redAddr(), WithRouting(RoutingDirect), WithClusterHTTPSeed(clusterHTTP.URL))
	if err != nil {
		t.Fatalf("connect rwDrop: %v", err)
	}
	defer rwDrop.Close()
	beforeDrop := owner1.queryCount()
	if _, err := QueryForKey(ctx, rwDrop, "orders", []byte("orders:1001"), "INSERT INTO orders VALUES ('DROP_WRITE')"); err == nil {
		t.Fatalf("expected error on dropped write")
	}
	if owner1.queryCount() != beforeDrop+1 {
		t.Fatalf("dropped write retried: count=%d want %d", owner1.queryCount(), beforeDrop+1)
	}

	// MOVED with reason="transaction" must be terminal (NEVER auto-retried on another node).
	owner2BeforeTx := owner2.queryCount()
	if _, err := QueryForKey(ctx, rwDrop, "orders", []byte("orders:1001"), "SELECT 'TRIGGER_TX_MOVED'"); !IsCode(err, CodeMoved) {
		t.Fatalf("expected terminal MOVED error for reason=transaction, got %v", err)
	}
	if owner2.queryCount() != owner2BeforeTx {
		t.Fatalf("MOVED reason=transaction auto-retried on owner2 (%d -> %d)", owner2BeforeTx, owner2.queryCount())
	}

	// 3. RO direct: range 2 -> mirror2, range 1 (no mirrors) -> CodeReadOnly!
	ro, err := Connect(ctx, owner1.redAddr(), WithMode(ModeReadOnly), WithRouting(RoutingDirect), WithClusterHTTPSeed(clusterHTTP.URL))
	if err != nil {
		t.Fatalf("connect ro: %v", err)
	}
	defer ro.Close()
	body, err = QueryForKey(ctx, ro, "orders", []byte("tenant-1"), "SELECT 1")
	if err != nil || !strings.Contains(string(body), `"mirror2"`) {
		t.Fatalf("ro tenant-1 expected mirror2, got body=%s err=%v", body, err)
	}
	if _, err := QueryForKey(ctx, ro, "orders", []byte("orders:1001"), "SELECT 1"); !IsCode(err, CodeReadOnly) {
		t.Fatalf("expected READ_ONLY when range has no hot_mirror_replicas, got %v", err)
	}
}

func TestB118dAutoDegradesToSingleEndpointOnUnreachablePeer(t *testing.T) {
	ctx := context.Background()
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen dead: %v", err)
	}
	deadAddr := "red://" + deadLn.Addr().String()
	_ = deadLn.Close()

	seed := startMockRedWirePeer(t, "seed-lb")
	seed.topology = func() []byte {
		return encodeTestTopologyV1(deadAddr, nil)
	}

	conn, err := Connect(ctx, seed.redAddr()+"?routing=auto")
	if err != nil {
		t.Fatalf("connect auto: %v", err)
	}
	defer conn.Close()
	if EffectiveRoutingModeOf(conn) != RoutingSingleEndpoint {
		t.Fatalf("expected single-endpoint degradation, got %q", EffectiveRoutingModeOf(conn))
	}
	body, err := conn.Query(ctx, "SELECT 1")
	if err != nil || !strings.Contains(string(body), `"seed-lb"`) {
		t.Fatalf("expected seed-lb query response, got body=%s err=%v", body, err)
	}
}
