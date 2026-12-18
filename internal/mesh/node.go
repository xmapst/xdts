// Package mesh provides authenticated, multiplexed connections between members
// of a trusted directory. It has no knowledge of the services using the streams.
package mesh

import (
	"context"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"maps"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/hashicorp/yamux"
	"xdts.io/mysql/internal/relay"
)

const (
	linkTimeout  = 1500 * time.Millisecond
	maxStreams   = 256
	routeTimeout = 3 * time.Second
)

var (
	ErrPeer  = errors.New("mesh: unknown or unverified member")
	ErrRoute = errors.New("mesh: no available route")
)

// Peer identifies an authorized member and its routing capabilities.
type Peer struct {
	Observed                 string
	RelayOnly                bool
	Active, Capacity         uint32
	DeviceID                 string
	ID, Address, Fingerprint string // host:port and hex SHA-256 of SubjectPublicKeyInfo
	Relay                    bool
	Anchor                   bool // maintain an outbound connection even without application traffic
}

// Config supplies the local identity, TLS credentials and dialer.
type Config struct {
	ID          string
	TLS         func() *tls.Config // immutable current certificate, roots and client CAs
	DialContext func(context.Context, string, string) (net.Conn, error)
	Relay       bool
	RelayPolicy string
	Relays      []string
}

type link struct {
	*yamux.Session
	peer     Peer
	via      string
	outbound bool
	rtt      time.Duration
	slots    chan struct{}
}

// Remember only the last useful and last unsuccessful path per destination.
type pathHint struct {
	via, failed string
	retryAt     time.Time
}

type retry struct {
	count int
	after time.Time
}

// Node implements net.Listener. Its owner dispatches incoming TLS connections
// negotiated with ALPN to AcceptTLS, allowing multiple services on the same port.
type Node struct {
	loads            map[string]load
	anchor           bool
	pool             *relay.Pool
	tunnels          map[string]chan struct{}
	lan              map[string]Hint
	cfg              Config
	ctx              context.Context
	cancel           context.CancelFunc
	incoming         chan net.Conn
	wake             chan struct{}
	dialing, routing chan struct{}
	mu               sync.Mutex
	members          map[string]Peer
	policy           relayPolicy
	canRelay         bool
	links            map[string]*link
	pending          map[string]chan struct{}
	wanted           map[string]bool
	retries          map[string]retry
	paths            map[string]pathHint
	streams          map[*Conn]struct{}
	stats            Status
	generation       uint64
	wg               sync.WaitGroup
}

type address string

// Network returns the mesh network name.
func (a address) Network() string { return "mesh" }

// String returns the local member identifier.
func (a address) String() string { return string(a) }

// Addr returns the mesh address of the listener.
func (n *Node) Addr() net.Addr { return address(n.cfg.ID) }

// Accept waits for the next authenticated application stream.
func (n *Node) Accept() (net.Conn, error) {
	select {
	case <-n.ctx.Done():
		return nil, net.ErrClosed
	case c := <-n.incoming:
		return c, nil
	}
}

// Update atomically publishes a committed view. Equal versions are allowed for
// changes in reachability (for example when a lease expires).
func (n *Node) Update(version uint64, peers []Peer) error {
	return n.update(version, peers, nil)
}

// UpdateWithRelayPolicy publishes the member directory and its routing policy
// together. Active connections disallowed by the policy are retired.
func (n *Node) UpdateWithRelayPolicy(version uint64, peers []Peer, mode string, relays []string) error {
	if err := ValidateRelayPolicy(n.cfg.ID, mode, relays); err != nil {
		return err
	}
	return n.update(version, peers, &relayPolicy{mode: mode, relays: slices.Clone(relays)})
}

func (n *Node) update(version uint64, peers []Peer, policy *relayPolicy) error {
	next := make(map[string]Peer, len(peers))
	loads := map[string]load{}
	devices := map[string]bool{}
	for _, p := range peers {
		host, port, err := net.SplitHostPort(p.Address)
		pin, e := hex.DecodeString(p.Fingerprint)
		if p.ID == "" || len(p.ID) > 255 || err != nil || host == "" || port == "" || e != nil || len(pin) != 32 || next[p.ID].ID != "" {
			return ErrPeer
		}
		if !ValidDeviceID(p.DeviceID) || devices[p.DeviceID] {
			return ErrPeer
		}
		devices[p.DeviceID] = true
		loads[p.ID] = load{p.Active, p.Capacity}
		p.Active, p.Capacity = 0, 0
		next[p.ID] = p
	}
	self := next[n.cfg.ID]
	canRelay := n.cfg.Relay && self.Relay
	delete(next, n.cfg.ID)
	n.mu.Lock()
	if n.ctx.Err() != nil {
		n.mu.Unlock()
		return net.ErrClosed
	}
	if version < n.stats.DirectoryVersion {
		n.mu.Unlock()
		return ErrPeer
	}
	n.loads = loads
	n.stats.DirectoryReady = true
	n.stats.DirectoryVersion = version
	policyChanged := policy != nil && (n.policy.mode != policy.mode || !slices.Equal(n.policy.relays, policy.relays))
	if policyChanged {
		n.policy = *policy
		clear(n.paths)
		clear(n.retries)
	}
	if !policyChanged && self.Anchor == n.anchor && canRelay == n.canRelay && maps.Equal(next, n.members) {
		n.mu.Unlock()
		return nil
	}
	for id, p := range n.members {
		if next[id] != p {
			delete(n.retries, id)
			delete(n.lan, p.DeviceID)
			delete(n.paths, id)
			if _, exists := next[id]; !exists {
				delete(n.wanted, id)
			}
		}
	}
	revoked := n.canRelay && !canRelay
	n.anchor = self.Anchor
	n.canRelay, n.members = canRelay, next
	retired := n.invalidateLocked(revoked, policyChanged && n.policy.mode == RelayPrefer)
	n.mu.Unlock()
	if !canRelay {
		devices = nil
	}
	n.pool.Prune(devices)
	closeLinks(retired)
	n.signal()
	return nil
}

// Reset retires connections and in-flight handshakes after a local TLS change.
func (n *Node) Reset() {
	n.mu.Lock()
	n.generation++
	n.pool.Prune(nil)
	retired := n.invalidateLocked(true, false)
	n.retries = map[string]retry{}
	n.paths = map[string]pathHint{}
	n.mu.Unlock()
	closeLinks(retired)
	n.signal()
}

func (n *Node) invalidateLocked(all, preferChanged bool) []*link {
	// Give an updated preference one chance to replace an existing fallback.
	// Keep working paths when none of the selected relays is connected.
	reconnect := preferChanged && slices.ContainsFunc(n.policy.relays, func(id string) bool {
		return n.dedicatedRelayLocked(id) != nil
	})
	retire := func(peer Peer, via string) bool {
		if all || peer != n.members[peer.ID] || !n.routeAllowedLocked(peer, via) {
			return true
		}
		policy := n.policyForLocked(peer)
		return reconnect && policy.mode == RelayPrefer && (!n.members[via].RelayOnly || !slices.Contains(policy.relays, via))
	}
	var retired []*link
	for id, l := range n.links {
		if retire(l.peer, l.via) || l.via != "" && !n.members[l.via].Relay {
			delete(n.links, id)
			retired = append(retired, l)
		}
	}
	// A relayed connection can outlive its destination's directory entry
	// without losing the link to the relay.
	for c := range n.streams {
		if retire(c.peer, c.via) {
			delete(n.streams, c)
			n.wg.Go(func() { _ = c.Conn.NetConn().SetDeadline(time.Now()); _ = c.Conn.NetConn().Close() })
		}
	}
	return retired
}

// Close stops the mesh listener and closes its links and streams.
func (n *Node) Close() error {
	n.mu.Lock()
	n.cancel()
	links := n.invalidateLocked(true, false)
	n.mu.Unlock()
	closeLinks(links)
	n.pool.Close()
	n.wg.Wait()
	return nil
}

func (n *Node) signal() {
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

// maintain keeps ring and anchor connections alive and retries failed direct paths.
func (n *Node) maintain() {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-tick.C:
		case <-n.wake:
		}
		n.mu.Lock()
		ids := slices.Sorted(maps.Keys(n.members))
		if len(ids) > 0 {
			i, _ := slices.BinarySearch(ids, n.cfg.ID)
			successor := ids[i%len(ids)]
			for _, id := range ids {
				p := n.members[id]
				policy := n.policyForLocked(p)
				if policy.mode == RelayPrefer || policy.mode == RelayRequired {
					continue
				}
				if n.wanted[id] || p.Anchor && (!n.anchor || n.deviceID() < p.DeviceID) || !n.anchor && id == successor && n.deviceID() < p.DeviceID {
					n.startLocked(p)
				}
			}
		}
		n.mu.Unlock()
	}
}

func (n *Node) startLocked(p Peer) chan struct{} {
	if n.ctx.Err() != nil || n.links[p.ID] != nil || time.Now().Before(n.retries[p.ID].after) {
		return nil
	}
	if wait := n.pending[p.ID]; wait != nil {
		return wait
	}
	select {
	case n.dialing <- struct{}{}:
	default:
		return nil
	}
	wait := make(chan struct{})
	n.pending[p.ID] = wait
	generation := n.generation
	hint := n.lan[p.DeviceID]
	n.wg.Go(func() {
		err := n.connect(p, generation)
		n.mu.Lock()
		changed := n.lan[p.DeviceID] != hint && n.members[p.ID] == p && n.links[p.ID] == nil
		n.mu.Unlock()
		if err != nil && changed {
			err = n.connect(p, generation)
		}
		<-n.dialing
		n.mu.Lock()
		defer n.mu.Unlock()
		if err != nil && n.links[p.ID] == nil && n.members[p.ID] == p && generation == n.generation {
			r := n.retries[p.ID]
			r.count++
			r.after = time.Now().Add(time.Second << min(4, r.count-1))
			n.retries[p.ID] = r
		}
		delete(n.pending, p.ID)
		close(wait)
	})
	return wait
}

// Resolve disambiguates endpoints whose services share one certificate.
func (n *Node) Resolve(address, pin string) (string, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	var id string
	for _, p := range n.members {
		if p.Address == address && p.Fingerprint == pin {
			if id != "" {
				return "", false
			}
			id = p.ID
		}
	}
	return id, id != ""
}

// Current reports whether the active directory matches a discovery reply.
func (n *Node) Current(version uint64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stats.DirectoryReady && n.stats.DirectoryVersion == version
}

// Contains checks membership without exposing mutable directory data.
func (n *Node) Contains(id, pin string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	p, ok := n.members[id]
	return ok && p.Fingerprint == pin && n.ctx.Err() == nil
}

// New creates a mesh listener and starts maintaining its peer connections.
func New(cfg Config) *Node {
	if cfg.DialContext == nil {
		cfg.DialContext = (&net.Dialer{}).DialContext
	}
	cfg.Relays = slices.Clone(cfg.Relays)
	policy := relayPolicy{mode: cfg.RelayPolicy, relays: cfg.Relays}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{cfg: cfg, policy: policy, ctx: ctx, cancel: cancel, incoming: make(chan net.Conn), wake: make(chan struct{}, 1),
		dialing: make(chan struct{}, 16), routing: make(chan struct{}, 128), pool: relay.New(128), tunnels: map[string]chan struct{}{},
		lan: map[string]Hint{}, members: map[string]Peer{}, links: map[string]*link{}, pending: map[string]chan struct{}{}, wanted: map[string]bool{}, retries: map[string]retry{}, paths: map[string]pathHint{}, streams: map[*Conn]struct{}{}, stats: Status{PeerID: cfg.ID}}
	n.wg.Go(n.maintain)
	return n
}

func closeLinks(links []*link) {
	for _, l := range links {
		_ = l.Close()
	}
}
