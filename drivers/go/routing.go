package reddb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/reddb-io/reddb-go/httpx"
	contract "github.com/reddb-io/reddb-go/internal/routing"
	"github.com/reddb-io/reddb-go/redwire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ReadConsistency string

const (
	ReadStrong           ReadConsistency = "strong"
	ReadLocal            ReadConsistency = "local"
	ReadBoundedStaleness ReadConsistency = "bounded_staleness"
)

type ReadOptions struct {
	Consistency ReadConsistency
	MaxLag      time.Duration
}

type ReadConn interface {
	QueryWithOptions(context.Context, string, ReadOptions, ...any) ([]byte, error)
}

type KeyRoutedConn interface {
	QueryForKey(ctx context.Context, collection string, shardKey []byte, sql string, params ...any) ([]byte, error)
}

type RoutedMetadataConn interface {
	ConnectionMode() ConnectionMode
	EffectiveRoutingMode() RoutingMode
}

// QueryWithOptions explicitly opts a SQL read into replica routing.
func QueryWithOptions(ctx context.Context, client Conn, sql string, options ReadOptions, params ...any) ([]byte, error) {
	if reader, ok := client.(ReadConn); ok {
		return reader.QueryWithOptions(ctx, sql, options, params...)
	}
	return nil, NewError("CONSISTENCY_UNSUPPORTED", "this connection cannot enforce read consistency")
}

// QueryForKey executes a single-key sharded query routed by 16,384-slot BLAKE3
// hash of (collection, shardKey).
func QueryForKey(ctx context.Context, client Conn, collection string, shardKey []byte, sql string, params ...any) ([]byte, error) {
	if keyed, ok := client.(KeyRoutedConn); ok {
		return keyed.QueryForKey(ctx, collection, shardKey, sql, params...)
	}
	return client.Query(ctx, sql, params...)
}

// ConnectionModeOf returns the active ConnectionMode for client.
func ConnectionModeOf(client Conn) ConnectionMode {
	if meta, ok := client.(RoutedMetadataConn); ok {
		return meta.ConnectionMode()
	}
	return ModeReadWrite
}

// EffectiveRoutingModeOf returns the effective RoutingMode for client.
func EffectiveRoutingModeOf(client Conn) RoutingMode {
	if meta, ok := client.(RoutedMetadataConn); ok {
		return meta.EffectiveRoutingMode()
	}
	return RoutingDirect
}

type topologySource interface {
	topology(context.Context, string) (*contract.Topology, error)
}

type clusterTopologySource interface {
	clusterTopology(context.Context) (map[string]any, error)
}

type clusterRangeRoute struct {
	collection            string
	rangeID               uint64
	slotStart             uint16
	slotEnd               uint16
	ownerID               string
	ownerAddr             string
	hotMirrorReplicaAddrs []string
	ownershipEpoch        uint64
	catalogVersion        uint64
	shardColumn           string
}

type clusterRoutingCache struct {
	slotRanges    map[string][]clusterRangeRoute
	hasUnsafePeer bool
}

func (c *clusterRoutingCache) size() int {
	total := 0
	for _, ranges := range c.slotRanges {
		total += len(ranges)
	}
	return total
}

func isTLSProtocol(protocol string) bool {
	return protocol == "reds" || protocol == "https" || protocol == "grpcs" || protocol == "wss"
}

func normalizeEndpointForProtocol(raw, protocol string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if strings.Contains(trimmed, "://") {
		parsed, err := url.Parse(trimmed)
		if err != nil {
			return ""
		}
		if isTLSProtocol(protocol) && !isTLSProtocol(strings.ToLower(parsed.Scheme)) {
			return ""
		}
		return contract.Address(trimmed, protocol)
	}
	return contract.Address(protocol+"://"+trimmed, protocol)
}

func numberFromAny(v any, fallback uint64) uint64 {
	switch n := v.(type) {
	case float64:
		if n >= 0 {
			return uint64(n)
		}
	case json.Number:
		if parsed, err := strconv.ParseUint(n.String(), 10, 64); err == nil {
			return parsed
		}
	case int:
		if n >= 0 {
			return uint64(n)
		}
	case int64:
		if n >= 0 {
			return uint64(n)
		}
	case uint64:
		return n
	}
	return fallback
}

func stringFromAny(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func (c *clusterRoutingCache) applyTopology(obj map[string]any, protocol string) int {
	if obj == nil {
		return 0
	}
	if c.slotRanges == nil {
		c.slotRanges = map[string][]clusterRangeRoute{}
	}
	isHTTP := protocol == "http" || protocol == "https"
	peerAddrByID := map[string]string{}
	sawUnsafe := false

	if peers, ok := obj["peers"].([]any); ok {
		for _, rawPeer := range peers {
			peer, ok := rawPeer.(map[string]any)
			if !ok {
				continue
			}
			nodeID := stringFromAny(peer["node_id"])
			if nodeID == "" {
				continue
			}
			rawAddr := ""
			if isHTTP {
				rawAddr = firstNonEmpty(stringFromAny(peer["http_addr"]), stringFromAny(peer["addr"]))
			} else {
				rawAddr = firstNonEmpty(stringFromAny(peer["redwire_addr"]), stringFromAny(peer["addr"]))
			}
			if rawAddr != "" {
				norm := normalizeEndpointForProtocol(rawAddr, protocol)
				if norm != "" {
					peerAddrByID[nodeID] = norm
				} else {
					sawUnsafe = true
				}
			}
		}
	}

	byColl := map[string][]clusterRangeRoute{}
	count := 0
	if ranges, ok := obj["ranges"].([]any); ok {
		for _, rawRange := range ranges {
			r, ok := rawRange.(map[string]any)
			if !ok {
				continue
			}
			coll := stringFromAny(r["collection"])
			if coll == "" {
				continue
			}
			ownerID := stringFromAny(r["owner_id"])
			rawOwner := ""
			if isHTTP {
				rawOwner = firstNonEmpty(stringFromAny(r["owner_http_addr"]), stringFromAny(r["owner_addr"]), peerAddrByID[ownerID])
			} else {
				rawOwner = firstNonEmpty(stringFromAny(r["owner_redwire_addr"]), peerAddrByID[ownerID], stringFromAny(r["owner_addr"]))
			}
			if rawOwner == "" {
				continue
			}
			ownerAddr := normalizeEndpointForProtocol(rawOwner, protocol)
			if ownerAddr == "" {
				sawUnsafe = true
				continue
			}

			var mirrors []string
			if rawMirrors, ok := r["hot_mirror_replicas"].([]any); ok {
				for _, rm := range rawMirrors {
					rep := strings.TrimSpace(stringFromAny(rm))
					if rep == "" {
						continue
					}
					addr := peerAddrByID[rep]
					if addr == "" && strings.Contains(rep, ":") {
						addr = normalizeEndpointForProtocol(rep, protocol)
					}
					if addr != "" {
						dup := false
						for _, existing := range mirrors {
							if existing == addr {
								dup = true
								break
							}
						}
						if !dup {
							mirrors = append(mirrors, addr)
						}
					} else if strings.Contains(rep, "://") {
						sawUnsafe = true
					}
				}
			}

			shardCol := stringFromAny(r["shard_column"])
			if shardCol == "" {
				shardCol = "id"
			}
			byColl[coll] = append(byColl[coll], clusterRangeRoute{
				collection:            coll,
				rangeID:               numberFromAny(r["range_id"], 0),
				slotStart:             uint16(numberFromAny(r["slot_start"], 0)),
				slotEnd:               uint16(numberFromAny(r["slot_end"], uint64(contract.HashSlotCount))),
				ownerID:               ownerID,
				ownerAddr:             ownerAddr,
				hotMirrorReplicaAddrs: mirrors,
				ownershipEpoch:        numberFromAny(r["ownership_epoch"], 1),
				catalogVersion:        numberFromAny(r["catalog_version"], 1),
				shardColumn:           shardCol,
			})
			count++
		}
	}

	for coll, routes := range byColl {
		sort.Slice(routes, func(i, j int) bool {
			if routes[i].slotStart != routes[j].slotStart {
				return routes[i].slotStart < routes[j].slotStart
			}
			return routes[i].rangeID < routes[j].rangeID
		})
		c.slotRanges[coll] = routes
	}
	c.hasUnsafePeer = sawUnsafe
	return count
}

func (c *clusterRoutingCache) applyMoved(moved *redwire.MovedRedirectError, protocol string) bool {
	if moved == nil || moved.Collection == "" {
		return false
	}
	ownerAddr := normalizeEndpointForProtocol(moved.OwnerAddr, protocol)
	if ownerAddr == "" {
		return false
	}
	routes := c.slotRanges[moved.Collection]
	updated := false
	for i := range routes {
		if routes[i].rangeID == moved.RangeID &&
			routes[i].ownershipEpoch <= moved.OwnershipEpoch &&
			routes[i].catalogVersion <= moved.CatalogVersion {
			routes[i].ownerAddr = ownerAddr
			routes[i].ownershipEpoch = moved.OwnershipEpoch
			routes[i].catalogVersion = moved.CatalogVersion
			updated = true
		}
	}
	return updated
}

func (c *clusterRoutingCache) routeKey(collection string, shardKey []byte) *clusterRangeRoute {
	routes := c.slotRanges[collection]
	if len(routes) == 0 {
		return nil
	}
	slot := contract.HashShardKeyToSlot(shardKey)
	for i := range routes {
		if slot >= routes[i].slotStart && slot < routes[i].slotEnd {
			cp := routes[i]
			return &cp
		}
	}
	return nil
}

func parseConnectionMode(raw string) (ConnectionMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "read-write", "read_write", "readwrite", "rw":
		return ModeReadWrite, nil
	case "read-only", "read_only", "readonly", "ro":
		return ModeReadOnly, nil
	default:
		return "", NewError(CodeInvalidArgument, fmt.Sprintf("invalid connection mode %q (expected read-only or read-write)", raw))
	}
}

func parseRoutingMode(raw string) (RoutingMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "auto":
		return RoutingAuto, nil
	case "direct":
		return RoutingDirect, nil
	case "single-endpoint", "single_endpoint", "single":
		return RoutingSingleEndpoint, nil
	default:
		return "", NewError(CodeInvalidArgument, fmt.Sprintf("invalid routing mode %q (expected auto, direct, or single-endpoint)", raw))
	}
}

func parseBoolParam(key, raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "true", "1", "on", "yes":
		return true, nil
	case "false", "0", "off", "no":
		return false, nil
	default:
		return false, NewError(CodeInvalidArgument, fmt.Sprintf("invalid boolean value %q for %s", raw, key))
	}
}

type resolvedRoutingConfig struct {
	mode                    ConnectionMode
	routing                 RoutingMode
	maxLag                  time.Duration
	hasMaxLag               bool
	disallowPrimaryFallback bool
	clusterHTTPSeed         string
	forcePrimary            bool
}

func resolveRoutingConfig(params url.Values, o *Options, protocol string) (resolvedRoutingConfig, error) {
	getParam := func(a, b string) string {
		if params == nil {
			return ""
		}
		if v := params.Get(a); v != "" {
			return v
		}
		if b != "" {
			return params.Get(b)
		}
		return ""
	}

	rawMode := string(o.Mode)
	if rawMode == "" {
		rawMode = getParam("mode", "")
	}
	mode, err := parseConnectionMode(rawMode)
	if err != nil {
		return resolvedRoutingConfig{}, err
	}

	rawRouting := string(o.Routing)
	if rawRouting == "" {
		rawRouting = getParam("routing", "")
	}
	routing, err := parseRoutingMode(rawRouting)
	if err != nil {
		return resolvedRoutingConfig{}, err
	}

	var maxLag time.Duration
	hasMaxLag := false
	if o.HasMaxLag {
		if o.MaxLag < 0 {
			return resolvedRoutingConfig{}, NewError(CodeInvalidArgument, "maxLag must be non-negative")
		}
		maxLag = o.MaxLag
		hasMaxLag = true
	} else if rawLag := getParam("maxLagMs", "max_lag_ms"); rawLag != "" {
		ms, perr := strconv.ParseInt(strings.TrimSpace(rawLag), 10, 64)
		if perr != nil || ms < 0 {
			return resolvedRoutingConfig{}, NewError(CodeInvalidArgument, fmt.Sprintf("invalid maxLagMs %q", rawLag))
		}
		maxLag = time.Duration(ms) * time.Millisecond
		hasMaxLag = true
	}

	allowFallback := mode != ModeReadOnly
	if o.AllowPrimaryFallback != nil {
		allowFallback = *o.AllowPrimaryFallback
	} else if rawFallback := getParam("allowPrimaryFallback", "allow_primary_fallback"); rawFallback != "" {
		parsedFallback, ferr := parseBoolParam("allowPrimaryFallback", rawFallback)
		if ferr != nil {
			return resolvedRoutingConfig{}, ferr
		}
		allowFallback = parsedFallback
	}

	seedRaw := strings.TrimSpace(o.ClusterHTTPSeed)
	if seedRaw == "" {
		seedRaw = strings.TrimSpace(getParam("clusterHttpSeed", "cluster_http_seed"))
	}
	clusterSeed := ""
	if seedRaw != "" {
		candidate := seedRaw
		if !strings.Contains(candidate, "://") {
			candidate = "http://" + candidate
		}
		parsedSeed, uerr := url.Parse(candidate)
		if uerr != nil || (parsedSeed.Scheme != "http" && parsedSeed.Scheme != "https") || parsedSeed.Hostname() == "" {
			return resolvedRoutingConfig{}, NewError(CodeInvalidArgument, fmt.Sprintf("invalid clusterHttpSeed %q", seedRaw))
		}
		if isTLSProtocol(protocol) && parsedSeed.Scheme != "https" {
			return resolvedRoutingConfig{}, NewError(CodeInvalidArgument, fmt.Sprintf("TLS connection (%s) refuses plaintext clusterHttpSeed %q", protocol, seedRaw))
		}
		clusterSeed = strings.TrimRight(parsedSeed.String(), "/")
	}

	return resolvedRoutingConfig{
		mode:                    mode,
		routing:                 routing,
		maxLag:                  maxLag,
		hasMaxLag:               hasMaxLag,
		disallowPrimaryFallback: !allowFallback,
		clusterHTTPSeed:         clusterSeed,
		forcePrimary:            strings.EqualFold(getParam("route", ""), "primary"),
	}, nil
}

func isReadOnlyAllowedSQL(sql string) bool {
	_, safe := contract.SQLPolicy(sql)
	if safe {
		return true
	}
	tokens := contract.Tokens(sql)
	if len(tokens) == 0 {
		return false
	}
	for _, t := range tokens {
		if t == ";" {
			return false
		}
	}
	first := tokens[0]
	if first == "BEGIN" || (first == "START" && len(tokens) > 1 && tokens[1] == "TRANSACTION") {
		for i := 0; i+1 < len(tokens); i++ {
			if tokens[i] == "READ" && tokens[i+1] == "ONLY" {
				return true
			}
		}
		return false
	}
	if first == "COMMIT" || first == "ROLLBACK" || first == "SHOW" || first == "EXPLAIN" || first == "DESCRIBE" || first == "DESC" {
		for _, t := range tokens {
			switch t {
			case "INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP", "COPY", "QUEUE":
				return false
			}
		}
		return true
	}
	return false
}

type routedConn struct {
	mu                                    sync.Mutex
	seed, primary, protocol, pinned       string
	session, broken, closed, forcePrimary bool
	mode                                  ConnectionMode
	requestedRouting                      RoutingMode
	effectiveRouting                      RoutingMode
	maxLag                                time.Duration
	hasMaxLag                             bool
	disallowPrimaryFallback               bool
	clusterHTTPSeed                       string
	clusterHTTPClient                     *http.Client
	clusterToken                          string
	clusterCache                          clusterRoutingCache
	clusterRefreshedAt                    time.Time
	clients                               map[string]Conn
	replicas                              []contract.Replica
	next                                  uint64
	refreshAt                             time.Time
	dial                                  func(context.Context, string) (Conn, error)
}

func (r *routedConn) ConnectionMode() ConnectionMode {
	if r.mode == ModeReadOnly {
		return ModeReadOnly
	}
	return ModeReadWrite
}

func (r *routedConn) EffectiveRoutingMode() RoutingMode {
	if r.effectiveRouting == RoutingSingleEndpoint {
		return RoutingSingleEndpoint
	}
	return RoutingDirect
}

func (r *routedConn) isSingleEndpoint() bool {
	return r.effectiveRouting == RoutingSingleEndpoint
}

func connectRouted(ctx context.Context, p *ParsedURI, o *Options) (Conn, error) {
	protocol := map[Kind]string{KindRedWire: "red", KindRedWires: "reds", KindHTTP: "http", KindHTTPS: "https", KindGRPC: "grpc", KindGRPCS: "grpcs"}[p.Kind]
	cfg, err := resolveRoutingConfig(p.Params, o, protocol)
	if err != nil {
		return nil, err
	}
	optsCopy := *o
	optsCopy.Mode = cfg.mode
	optsCopy.Routing = cfg.routing
	optsCopy.MaxLag = cfg.maxLag
	optsCopy.HasMaxLag = cfg.hasMaxLag
	optsCopy.ClusterHTTPSeed = cfg.clusterHTTPSeed

	seed := contract.Address(protocol+"://"+net.JoinHostPort(p.Host, strconv.Itoa(p.Port))+p.Path, protocol)
	initial, err := connectDirect(ctx, p, &optsCopy)
	if err != nil {
		return nil, err
	}
	effective := RoutingDirect
	if cfg.routing == RoutingSingleEndpoint {
		effective = RoutingSingleEndpoint
	}
	router := &routedConn{
		seed:                    seed,
		primary:                 seed,
		protocol:                protocol,
		clients:                 map[string]Conn{seed: initial},
		forcePrimary:            cfg.forcePrimary,
		mode:                    cfg.mode,
		requestedRouting:        cfg.routing,
		effectiveRouting:        effective,
		maxLag:                  cfg.maxLag,
		hasMaxLag:               cfg.hasMaxLag,
		disallowPrimaryFallback: cfg.disallowPrimaryFallback,
		clusterHTTPSeed:         cfg.clusterHTTPSeed,
		clusterToken:            optsCopy.Token,
		clusterHTTPClient:       &http.Client{Timeout: 5 * time.Second},
	}
	router.dial = func(ctx context.Context, address string) (Conn, error) {
		target, err := ParseURI(address)
		if err != nil {
			return nil, err
		}
		clone := *p
		clone.Host = target.Host
		clone.Port = target.Port
		clone.Path = target.Path
		return connectDirect(ctx, &clone, &optsCopy)
	}
	if cfg.routing != RoutingSingleEndpoint {
		if err := router.refresh(ctx); err != nil {
			_ = router.Close()
			return nil, err
		}
		if router.clusterHTTPSeed != "" && !router.isSingleEndpoint() {
			router.refreshClusterTopology(ctx, cfg.routing == RoutingAuto)
		}
	}
	return router, nil
}

func (r *routedConn) endpoint(ctx context.Context, address string) (Conn, error) {
	if r.isSingleEndpoint() && address != r.seed {
		return nil, NewError(CodeProtocol, fmt.Sprintf("single-endpoint mode refuses to dial peer %q", address))
	}
	if client, ok := r.clients[address]; ok {
		return client, nil
	}
	bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	client, err := r.dial(bounded, address)
	if err != nil {
		return nil, err
	}
	if err = client.Ping(bounded); err != nil {
		_ = client.Close()
		return nil, err
	}
	r.clients[address] = client
	return client, nil
}

func authError(err error) bool {
	var refusal *httpx.ResponseError
	if errors.As(err, &refusal) && (refusal.Status == 401 || refusal.Status == 403) {
		return true
	}
	var driver *Error
	return errors.As(err, &driver) && driver.Code == CodeAuthRefused || status.Code(err) == codes.Unauthenticated || status.Code(err) == codes.PermissionDenied
}

func networkError(err error) bool {
	var network net.Error
	var driver *Error
	return errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.As(err, &driver) && driver.Code == CodeNetwork ||
		status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded
}

func (r *routedConn) discover(ctx context.Context, address string) (*contract.Topology, error) {
	bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	client, err := r.dial(bounded, address)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	source, ok := client.(topologySource)
	if !ok {
		return nil, nil
	}
	return source.topology(bounded, r.protocol)
}

func (r *routedConn) refresh(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.isSingleEndpoint() || r.pinned != "" || r.closed {
		return nil
	}
	r.refreshAt = time.Now().Add(30 * time.Second)
	budget, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	candidates := []string{r.primary, r.seed}
	for _, replica := range r.replicas {
		candidates = append(candidates, replica.Addr)
	}
	sawUnreachableOrUnsafePrimary := false
	for index := 0; index < len(candidates) && index < 258 && budget.Err() == nil; index++ {
		topology, err := r.discover(budget, candidates[index])
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if authError(err) {
				return err
			}
			continue
		}
		if topology == nil || topology.Version != 1 {
			continue
		}
		primary := contract.Address(topology.Primary.Addr, r.protocol)
		if primary == "" {
			if topology.Primary.Addr != "" {
				sawUnreachableOrUnsafePrimary = true
			}
			continue
		}
		present := false
		for _, candidate := range candidates {
			present = present || candidate == primary
		}
		if !present {
			candidates = append(candidates, primary)
		}
		if _, err = r.endpoint(budget, primary); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if primary != r.seed {
				sawUnreachableOrUnsafePrimary = true
			}
			continue
		}
		replicas := []contract.Replica{}
		for rIdx, replica := range topology.Replicas {
			if rIdx >= 256 || budget.Err() != nil {
				break
			}
			replica.Addr = contract.Address(replica.Addr, r.protocol)
			if replica.Addr == "" || replica.Addr == primary || !replica.Healthy || replica.Rebootstrapping {
				continue
			}
			if _, err = r.endpoint(budget, replica.Addr); err == nil {
				replicas = append(replicas, replica)
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.primary = primary
		r.replicas = replicas
		keep := map[string]bool{r.seed: true, primary: true}
		for _, replica := range replicas {
			keep[replica.Addr] = true
		}
		for address, client := range r.clients {
			if !keep[address] {
				_ = client.Close()
				delete(r.clients, address)
			}
		}
		if primary == candidates[index] {
			return nil
		}
	}
	if (r.requestedRouting == "" || r.requestedRouting == RoutingAuto) && sawUnreachableOrUnsafePrimary {
		r.primary = r.seed
		r.replicas = nil
		r.effectiveRouting = RoutingSingleEndpoint
		return nil
	}
	return ctx.Err()
}

func (r *routedConn) fetchClusterTopologyPayload(ctx context.Context) map[string]any {
	if r.clusterHTTPSeed != "" {
		httpc := r.clusterHTTPClient
		if httpc == nil {
			httpc = &http.Client{Timeout: 5 * time.Second}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.clusterHTTPSeed+"/cluster/topology", nil)
		if err != nil {
			return nil
		}
		if r.clusterToken != "" {
			req.Header.Set("authorization", "Bearer "+r.clusterToken)
		}
		if r.mode == ModeReadOnly {
			req.Header.Set("x-reddb-read-only", "true")
		}
		resp, err := httpc.Do(req)
		if err != nil {
			return nil
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil
		}
		var obj map[string]any
		dec := json.NewDecoder(resp.Body)
		dec.UseNumber()
		if err := dec.Decode(&obj); err != nil {
			return nil
		}
		return obj
	}
	if seedClient, ok := r.clients[r.seed]; ok {
		if src, ok := seedClient.(clusterTopologySource); ok {
			obj, err := src.clusterTopology(ctx)
			if err == nil {
				return obj
			}
		}
	}
	return nil
}

func (r *routedConn) refreshClusterTopology(ctx context.Context, probeReachability bool) int {
	if r.isSingleEndpoint() {
		return 0
	}
	obj := r.fetchClusterTopologyPayload(ctx)
	r.clusterRefreshedAt = time.Now()
	if obj == nil {
		return 0
	}
	count := r.clusterCache.applyTopology(obj, r.protocol)
	if r.requestedRouting == "" || r.requestedRouting == RoutingAuto {
		if count == 0 && r.clusterCache.hasUnsafePeer {
			r.effectiveRouting = RoutingSingleEndpoint
			return 0
		}
		if probeReachability && count > 0 {
			seen := map[string]bool{}
			var addrs []string
			for _, routes := range r.clusterCache.slotRanges {
				for _, route := range routes {
					if r.mode == ModeReadOnly {
						for _, rep := range route.hotMirrorReplicaAddrs {
							if !seen[rep] {
								seen[rep] = true
								addrs = append(addrs, rep)
							}
						}
						if !r.disallowPrimaryFallback && !seen[route.ownerAddr] {
							seen[route.ownerAddr] = true
							addrs = append(addrs, route.ownerAddr)
						}
					} else if !seen[route.ownerAddr] {
						seen[route.ownerAddr] = true
						addrs = append(addrs, route.ownerAddr)
					}
				}
			}
			if len(addrs) > 0 {
				reachable := 0
				for _, addr := range addrs {
					if _, err := r.endpoint(ctx, addr); err == nil {
						reachable++
						break
					}
				}
				if reachable == 0 {
					r.effectiveRouting = RoutingSingleEndpoint
					return 0
				}
			}
		}
	}
	return count
}

func (r *routedConn) eligibleReplicas(options *ReadOptions, exclude string) []contract.Replica {
	if r.forcePrimary || (options != nil && options.Consistency == ReadStrong) {
		return nil
	}
	hasLagLimit := false
	var lagLimit time.Duration
	if options != nil && options.Consistency == ReadBoundedStaleness {
		hasLagLimit = true
		lagLimit = options.MaxLag
	} else if r.hasMaxLag {
		hasLagLimit = true
		lagLimit = r.maxLag
	}
	var out []contract.Replica
	for _, replica := range r.replicas {
		if exclude != "" && replica.Addr == exclude {
			continue
		}
		if hasLagLimit && time.Duration(replica.LagMS)*time.Millisecond > lagLimit {
			continue
		}
		out = append(out, replica)
	}
	return out
}

func invokeRouted[T any](r *routedConn, ctx context.Context, sql string, read bool, options *ReadOptions, operation func(Conn) (T, error)) (T, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var zero T
	if r.closed || r.broken {
		return zero, NewError(CodeClosed, "connection is closed")
	}
	if r.mode == ModeReadOnly {
		if sql != "" {
			if !isReadOnlyAllowedSQL(sql) {
				return zero, NewError(CodeReadOnly, "write or read-write statement rejected on a read-only connection")
			}
		} else if !read {
			return zero, NewError(CodeReadOnly, "write operation rejected on a read-only connection")
		}
	}
	if options != nil && (options.Consistency != ReadLocal && options.Consistency != ReadStrong && options.Consistency != ReadBoundedStaleness || options.MaxLag < 0) {
		return zero, NewError("CONSISTENCY_UNSUPPORTED", "unsupported read consistency")
	}
	if r.isSingleEndpoint() {
		client, err := r.endpoint(ctx, r.seed)
		if err != nil {
			return zero, err
		}
		return operation(client)
	}
	if r.pinned == "" && !time.Now().Before(r.refreshAt) {
		if err := r.refresh(ctx); err != nil {
			return zero, err
		}
	}
	if r.isSingleEndpoint() {
		client, err := r.endpoint(ctx, r.seed)
		if err != nil {
			return zero, err
		}
		return operation(client)
	}
	state, safe := "primary", false
	if sql != "" {
		state, safe = contract.SQLPolicy(sql)
	}
	read = read || (safe && (options != nil || r.mode == ModeReadOnly))
	eligible := r.eligibleReplicas(options, "")

	address := r.primary
	if r.pinned != "" {
		address = r.pinned
	} else if read && len(eligible) > 0 {
		address = eligible[r.next%uint64(len(eligible))].Addr
		r.next++
	} else if r.mode == ModeReadOnly && r.disallowPrimaryFallback {
		return zero, NewError(CodeReadOnly, "no healthy lag-eligible replica available and allowPrimaryFallback is false")
	}
	if state == "begin" || state == "session" {
		r.pinned = address
		r.session = r.session || state == "session"
	}
	client, err := r.endpoint(ctx, address)
	var result T
	if err == nil {
		result, err = operation(client)
	}
	if err == nil {
		if state == "end" && !r.session {
			r.pinned = ""
		}
		return result, nil
	}
	if !networkError(err) {
		return zero, err
	}
	r.refreshAt = time.Time{}
	if client := r.clients[address]; client != nil {
		_ = client.Close()
		delete(r.clients, address)
	}
	if r.pinned != "" {
		r.broken = true
	}
	if r.pinned != "" || !read || ctx.Err() != nil {
		return zero, err
	}
	if err = r.refresh(ctx); err != nil {
		return zero, err
	}
	remaining := r.eligibleReplicas(options, address)
	if len(remaining) > 0 {
		nextAddr := remaining[r.next%uint64(len(remaining))].Addr
		r.next++
		client, err = r.endpoint(ctx, nextAddr)
		if err != nil {
			return zero, err
		}
		return operation(client)
	}
	if r.mode == ModeReadOnly && r.disallowPrimaryFallback {
		return zero, NewError(CodeReadOnly, "replica failed and allowPrimaryFallback is false")
	}
	client, err = r.endpoint(ctx, r.primary)
	if err != nil {
		return zero, err
	}
	return operation(client)
}

func (r *routedConn) QueryForKey(ctx context.Context, collection string, shardKey []byte, sql string, params ...any) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.broken {
		return nil, NewError(CodeClosed, "connection is closed")
	}
	if r.mode == ModeReadOnly && !isReadOnlyAllowedSQL(sql) {
		return nil, NewError(CodeReadOnly, "write or read-write statement rejected on a read-only connection")
	}
	if r.isSingleEndpoint() || r.pinned != "" {
		target := r.pinned
		if target == "" {
			target = r.seed
		}
		client, err := r.endpoint(ctx, target)
		if err != nil {
			return nil, err
		}
		return client.Query(ctx, sql, params...)
	}
	if r.clusterCache.size() == 0 || time.Since(r.clusterRefreshedAt) >= 30*time.Second {
		r.refreshClusterTopology(ctx, false)
	}
	if r.isSingleEndpoint() {
		client, err := r.endpoint(ctx, r.seed)
		if err != nil {
			return nil, err
		}
		return client.Query(ctx, sql, params...)
	}
	_, isRead := contract.SQLPolicy(sql)
	route := r.clusterCache.routeKey(collection, shardKey)
	if route == nil {
		r.refreshClusterTopology(ctx, false)
		route = r.clusterCache.routeKey(collection, shardKey)
	}
	if route == nil {
		if r.mode == ModeReadOnly && r.disallowPrimaryFallback {
			return nil, NewError(CodeReadOnly, fmt.Sprintf("no sharded route cached for collection %q and allowPrimaryFallback is false", collection))
		}
		client, err := r.endpoint(ctx, r.primary)
		if err != nil {
			return nil, err
		}
		return client.Query(ctx, sql, params...)
	}

	pickTarget := func(cur *clusterRangeRoute) (string, bool, error) {
		if r.mode == ModeReadOnly {
			if len(cur.hotMirrorReplicaAddrs) > 0 {
				addr := cur.hotMirrorReplicaAddrs[r.next%uint64(len(cur.hotMirrorReplicaAddrs))]
				r.next++
				return addr, true, nil
			}
			if r.disallowPrimaryFallback {
				return "", false, NewError(CodeReadOnly, fmt.Sprintf("no hot_mirror_replicas available for collection %q and allowPrimaryFallback is false", collection))
			}
		}
		return cur.ownerAddr, false, nil
	}

	const maxMovedRetries = 4
	attempt := 0
	for {
		addr, isReplica, perr := pickTarget(route)
		if perr != nil {
			return nil, perr
		}
		client, err := r.endpoint(ctx, addr)
		var out []byte
		if err == nil {
			out, err = client.Query(ctx, sql, params...)
		}
		if err == nil {
			return out, nil
		}
		var moved *redwire.MovedRedirectError
		if errors.As(err, &moved) && attempt < maxMovedRetries {
			// NEVER auto-retry a MOVED redirect whose reason is "transaction":
			// replaying a transactional query outside its transaction on another
			// node would violate atomicity. Treat as terminal!
			if strings.EqualFold(strings.TrimSpace(moved.Reason), "transaction") {
				return nil, err
			}
			attempt++
			if !r.clusterCache.applyMoved(moved, r.protocol) {
				r.refreshClusterTopology(ctx, false)
			}
			if nextRoute := r.clusterCache.routeKey(collection, shardKey); nextRoute != nil {
				route = nextRoute
				continue
			}
			if fallbackAddr := normalizeEndpointForProtocol(moved.OwnerAddr, r.protocol); fallbackAddr != "" && (r.mode != ModeReadOnly || !r.disallowPrimaryFallback) {
				cp := *route
				cp.ownerAddr = fallbackAddr
				cp.hotMirrorReplicaAddrs = nil
				route = &cp
				continue
			}
			return nil, err
		}
		if !networkError(err) {
			return nil, err
		}
		if failed := r.clients[addr]; failed != nil {
			_ = failed.Close()
			delete(r.clients, addr)
		}
		// NEVER auto-retry ambiguous writes after transport drop!
		if !isRead || attempt >= 1 || ctx.Err() != nil {
			return nil, err
		}
		attempt++
		if isReplica && len(route.hotMirrorReplicaAddrs) > 1 {
			var filtered []string
			for _, a := range route.hotMirrorReplicaAddrs {
				if a != addr {
					filtered = append(filtered, a)
				}
			}
			cp := *route
			cp.hotMirrorReplicaAddrs = filtered
			route = &cp
			continue
		}
		r.refreshClusterTopology(ctx, false)
		refreshed := r.clusterCache.routeKey(collection, shardKey)
		if refreshed == nil {
			return nil, err
		}
		route = refreshed
	}
}

func (r *routedConn) Query(ctx context.Context, sql string, params ...any) ([]byte, error) {
	return invokeRouted(r, ctx, sql, false, nil, func(c Conn) ([]byte, error) { return c.Query(ctx, sql, params...) })
}
func (r *routedConn) QueryWithOptions(ctx context.Context, sql string, options ReadOptions, params ...any) ([]byte, error) {
	return invokeRouted(r, ctx, sql, false, &options, func(c Conn) ([]byte, error) { return c.Query(ctx, sql, params...) })
}
func (r *routedConn) Exec(ctx context.Context, sql string, params ...any) (Result, error) {
	body, err := r.Query(ctx, sql, params...)
	if err != nil {
		return Result{}, err
	}
	return execResultFromJSON(body)
}
func (r *routedConn) Insert(ctx context.Context, col string, payload any) error {
	_, err := invokeRouted(r, ctx, "", false, nil, func(c Conn) (bool, error) { return true, c.Insert(ctx, col, payload) })
	return err
}
func (r *routedConn) BulkInsert(ctx context.Context, col string, rows []any) (*BulkInsertResult, error) {
	return invokeRouted(r, ctx, "", false, nil, func(c Conn) (*BulkInsertResult, error) { return c.BulkInsert(ctx, col, rows) })
}
func (r *routedConn) Get(ctx context.Context, col, id string) ([]byte, error) {
	return invokeRouted(r, ctx, "", true, nil, func(c Conn) ([]byte, error) { return c.Get(ctx, col, id) })
}
func (r *routedConn) Delete(ctx context.Context, col, id string) error {
	_, err := invokeRouted(r, ctx, "", false, nil, func(c Conn) (bool, error) { return true, c.Delete(ctx, col, id) })
	return err
}
func (r *routedConn) Ping(ctx context.Context) error {
	_, err := invokeRouted(r, ctx, "", true, nil, func(c Conn) (bool, error) { return true, c.Ping(ctx) })
	return err
}
func (r *routedConn) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	var errs []error
	for _, client := range r.clients {
		errs = append(errs, client.Close())
	}
	r.clients = map[string]Conn{}
	return errors.Join(errs...)
}

func (r *redwireFacade) topology(ctx context.Context, protocol string) (*contract.Topology, error) {
	data, err := r.conn.Topology(ctx, protocol)
	if err != nil || data == nil {
		return nil, err
	}
	return contract.Decode(data)
}
func (g *grpcFacade) topology(ctx context.Context, protocol string) (*contract.Topology, error) {
	data, err := g.c.Topology(ctx, protocol)
	if err != nil {
		return nil, err
	}
	return contract.Decode(data)
}
func (h *httpFacade) topology(ctx context.Context, protocol string) (*contract.Topology, error) {
	data, err := h.c.Topology(ctx, protocol)
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	var topology contract.Topology
	err = json.Unmarshal(encoded, &topology)
	return &topology, err
}
func (h *httpFacade) clusterTopology(ctx context.Context) (map[string]any, error) {
	return h.c.ClusterTopology(ctx)
}
