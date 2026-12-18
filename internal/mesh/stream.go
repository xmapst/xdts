package mesh

import (
	"cmp"
	"context"
	"crypto/tls"
	"io"
	"net"
	"slices"
	"sync"
	"time"
)

// StreamALPN identifies the end-to-end TLS session on a multiplexed mesh stream.
const StreamALPN = "xdts-stream/1"

// Conn is an end-to-end authenticated byte stream, including on relayed paths.
type Conn struct {
	*tls.Conn
	node *Node
	peer Peer
	via  string
	once sync.Once
}

// PeerID returns the authenticated remote member identifier.
func (c *Conn) PeerID() string { return c.peer.ID }

// Via returns the relay identifier or an empty string for a direct connection.
func (c *Conn) Via() string { return c.via }

// Close closes the authenticated stream and removes it from the node.
func (c *Conn) Close() error {
	var err error
	c.once.Do(func() {
		c.node.mu.Lock()
		delete(c.node.streams, c)
		c.node.mu.Unlock()
		err = c.Conn.Close()
	})
	return err
}

func (n *Node) track(t *tls.Conn, l *link, p Peer) (*Conn, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ctx.Err() != nil || n.members[p.ID] != p || n.links[l.peer.ID] != l {
		return nil, ErrPeer
	}
	c := &Conn{Conn: t, node: n, peer: p, via: l.via}
	n.streams[c] = struct{}{}
	return c, nil
}

// DialContext opens a stream to a member using the mesh routing policy.
func (n *Node) DialContext(ctx context.Context, network, id string) (net.Conn, error) {
	if network != "mesh" {
		return nil, net.UnknownNetworkError(network)
	}
	return n.DialPeer(ctx, id)
}

// DialPeer opens a stream on an available link or dials a new route under the
// current policy. Established streams remain on their original links.
func (n *Node) DialPeer(ctx context.Context, id string) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Cap route selection even when no caller deadline was supplied.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	n.mu.Lock()
	p, ok := n.members[id]
	policy := n.policyForLocked(p)
	n.mu.Unlock()
	if n.ctx.Err() != nil {
		return nil, net.ErrClosed
	}
	if !ok {
		return nil, ErrPeer
	}
	var l *link
	if policy.mode == RelayPrefer || policy.mode == RelayRequired {
		l = n.fallback(ctx, p, policy.relays, nil)
	}
	if l == nil && policy.mode != RelayRequired {
		l = n.direct(ctx, p)
		if l == nil {
			l = n.fallback(ctx, p, nil, policy.relays)
		}
	}
	// A crossed dial may supersede a link while opening the first stream.
	// Retry once only on its authenticated replacement, before handing any
	// application bytes to the caller.
	for attempt := 0; attempt < 2 && l != nil; attempt++ {
		if c, err := n.open(ctx, l, p); err == nil {
			n.mu.Lock()
			if l.via != "" {
				n.stats.RelayDials++
			} else {
				n.stats.DirectDials++
			}
			n.mu.Unlock()
			return c, nil
		}
		n.mu.Lock()
		next := n.links[p.ID]
		n.mu.Unlock()
		if next == l || next == nil || next.peer != p {
			break
		}
		l = next
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n.mu.Lock()
	n.stats.Failures++
	n.mu.Unlock()
	return nil, ErrRoute
}

// A non-empty selection limits candidates to those dedicated relays, in order.
// Automatic selection ranks other usable relays after explicit attempts.
func (n *Node) relays(target string, selected, excluded []string) []*link {
	n.mu.Lock()
	defer n.mu.Unlock()
	var links []*link
	if len(selected) != 0 {
		for _, id := range selected {
			if l := n.dedicatedRelayLocked(id); id != target && l != nil {
				links = append(links, l)
			}
		}
		return links
	}
	for id, l := range n.links {
		if l.via == "" && id != target && l.peer.Relay && !l.IsClosed() && !(l.peer.RelayOnly && slices.Contains(excluded, id)) {
			links = append(links, l)
		}
	}
	hint := n.paths[target]
	now := time.Now()
	rank := func(l *link) int {
		switch {
		case l.peer.ID == hint.failed && now.Before(hint.retryAt):
			return 5
		case l.peer.ID == hint.via:
			return 0
		case l.peer.RelayOnly:
			return 1
		case l.peer.Anchor:
			return 2
		default:
			return 3
		}
	}
	usage := func(l *link) uint64 {
		v := n.loads[l.peer.ID]
		if v.capacity == 0 {
			return 0
		}
		return uint64(v.active) * 100 / uint64(v.capacity)
	}
	slices.SortFunc(links, func(a, b *link) int {
		return cmp.Or(cmp.Compare(rank(a), rank(b)), cmp.Compare(usage(a), usage(b)), cmp.Compare(a.rtt, b.rtt), cmp.Compare(a.peer.ID, b.peer.ID))
	})
	return links
}

// startStream opens a multiplexed stream within the caller's deadline.
func (n *Node) startStream(ctx context.Context, l *link) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result := make(chan net.Conn)
	n.mu.Lock()
	if n.ctx.Err() != nil || n.links[l.peer.ID] != l || !l.reserve() {
		n.mu.Unlock()
		return nil, ErrRoute
	}
	n.wg.Go(func() {
		raw, err := l.Open()
		if err != nil {
			<-l.slots
			close(result)
			return
		}
		c := &limitedConn{Conn: raw, link: l}
		select {
		case result <- c:
		case <-ctx.Done():
			_ = c.Close()
		}
	})
	n.mu.Unlock()
	select {
	case c, ok := <-result:
		if !ok {
			return nil, ErrRoute
		}
		return c, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (n *Node) open(ctx context.Context, l *link, p Peer) (*Conn, error) {
	bounded, cancel := context.WithTimeout(ctx, routeTimeout)
	defer cancel()
	raw, err := n.startStream(bounded, l)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = raw.Close()
		}
	}()
	deadline, _ := bounded.Deadline()
	_ = raw.SetDeadline(deadline)
	stop := context.AfterFunc(bounded, func() { _ = raw.SetDeadline(time.Now()) })
	defer stop()
	secured := tls.Client(raw, n.clientConfig(p, StreamALPN))
	if err = secured.HandshakeContext(bounded); err != nil {
		return nil, err
	}
	state := secured.ConnectionState()
	if state.NegotiatedProtocol != StreamALPN || !p.verified(state) {
		return nil, ErrPeer
	}
	// TLS 1.3 clients can finish before the server verifies their certificate.
	var ack [1]byte
	if _, err = io.ReadFull(secured, ack[:]); err != nil || ack[0] != 1 || !stop() {
		return nil, ErrPeer
	}
	_ = raw.SetDeadline(time.Time{})
	c, err := n.track(secured, l, p)
	ok = err == nil
	return c, err
}

func (n *Node) receive(l *link, raw net.Conn) {
	defer func() { <-n.routing }()
	accepted := false
	defer func() {
		if !accepted {
			_ = raw.Close()
		}
	}()
	_ = raw.SetDeadline(time.Now().Add(routeTimeout))
	p := l.peer
	cfg := n.cfg.TLS().Clone()
	cfg.NextProtos = []string{StreamALPN}
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	cfg.MinVersion = tls.VersionTLS13
	secured := tls.Server(raw, cfg)
	if err := secured.HandshakeContext(n.ctx); err != nil {
		return
	}
	state := secured.ConnectionState()
	if state.NegotiatedProtocol != StreamALPN || !p.verified(state) {
		return
	}
	c, err := n.track(secured, l, p)
	if err != nil {
		return
	}
	if _, err = secured.Write([]byte{1}); err != nil {
		_ = c.Close()
		return
	}
	_ = raw.SetDeadline(time.Time{})
	select {
	case n.incoming <- c:
		accepted = true
	case <-l.CloseChan():
		_ = c.Close()
	case <-n.ctx.Done():
		_ = c.Close()
	case <-time.After(routeTimeout):
		_ = c.Close()
	}
}

// reserve claims capacity before a concurrent stream can consume the last slot.
func (l *link) reserve() bool {
	select {
	case l.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

type limitedConn struct {
	net.Conn
	link *link
	once sync.Once
}

// Close closes the stream and releases its link slot.
func (c *limitedConn) Close() error {
	var err error
	c.once.Do(func() { err = c.Conn.Close(); <-c.link.slots })
	return err
}
