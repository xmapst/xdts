package mesh

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"time"

	"xdts.io/mysql/internal/relay"
)

// AcceptRelay dispatches an authenticated relay control connection. The
// registration is tied to the direct link and its directory authorization.
func (n *Node) AcceptRelay(c *tls.Conn) error {
	state := c.ConnectionState()
	if state.NegotiatedProtocol != relay.ALPN || state.Version != tls.VersionTLS13 || len(state.PeerCertificates) == 0 {
		return ErrPeer
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	peer := n.byDeviceLocked(DeviceID(state.PeerCertificates[0].Raw))
	l := n.links[peer.ID]
	if !n.canRelay || n.ctx.Err() != nil || l == nil || l.via != "" || !peer.verified(state) {
		return ErrPeer
	}
	n.wg.Go(func() {
		ctx, cancel := context.WithDeadline(n.ctx, expires(state, n.cfg.TLS()))
		defer cancel()
		go func() {
			select {
			case <-l.CloseChan():
				cancel()
			case <-ctx.Done():
			}
		}()
		_ = n.pool.Serve(ctx, c, peer.DeviceID)
	})
	return nil
}

// AcceptSession hands an incoming session socket to the relay pool after admission.
func (n *Node) AcceptSession(c net.Conn, admit func(string) bool) error {
	return n.pool.Session(c, admit)
}

func (n *Node) relayControl(ctx context.Context, p Peer) (*tls.Conn, error) {
	raw, err := n.dialRelay(ctx, p)
	if err != nil {
		return nil, err
	}
	c := tls.Client(raw, n.clientConfig(p, relay.ALPN))
	deadline, _ := ctx.Deadline()
	_ = c.SetDeadline(deadline)
	if err = c.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, err
	}
	state := c.ConnectionState()
	if state.NegotiatedProtocol != relay.ALPN || !p.verified(state) {
		_ = raw.Close()
		return nil, ErrPeer
	}
	return c, nil
}

// maintainRegistration runs only on the small set of maintained direct links.
// No per-peer relay address or separate listener is needed.
func (n *Node) maintainRegistration(l *link) {
	ctx, cancel := context.WithCancel(n.ctx)
	defer cancel()
	go func() {
		select {
		case <-ctx.Done():
		case <-l.CloseChan():
			cancel()
		}
	}()
	for backoff := time.Second; ctx.Err() == nil; backoff = min(time.Minute, backoff*2) {
		attempt, stop := context.WithTimeout(ctx, routeTimeout)
		c, err := n.relayControl(attempt, l.peer)
		stop()
		if err == nil {
			closeOnCancel := context.AfterFunc(ctx, func() { _ = c.NetConn().Close() })
			_ = relay.Join(c, func(i relay.Invitation) {
				n.mu.Lock()
				defer n.mu.Unlock()
				peer := n.byDeviceLocked(i.Peer)
				if ctx.Err() != nil || peer.ID == "" || !n.routeAllowedLocked(peer, l.peer.ID) || n.links[peer.ID] != nil || n.links[l.peer.ID] != l {
					return
				}
				select {
				case n.routing <- struct{}{}:
					n.wg.Go(func() { defer func() { <-n.routing }(); n.acceptInvitation(ctx, l.peer, i) })
				default:
				}
			})
			closeOnCancel()
			_ = c.Close()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
	}
}

func (n *Node) socket(ctx context.Context, via Peer, i relay.Invitation) (net.Conn, error) {
	raw, err := n.dialRelay(ctx, via)
	if err != nil {
		return nil, err
	}
	if err = i.Attach(raw); err != nil {
		_ = raw.Close()
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	_ = raw.SetDeadline(deadline)
	return raw, nil
}

func (n *Node) acceptInvitation(parent context.Context, via Peer, i relay.Invitation) {
	ctx, cancel := context.WithTimeout(parent, routeTimeout)
	defer cancel()
	raw, err := n.socket(ctx, via, i)
	if err != nil {
		return
	}
	cfg := n.cfg.TLS().Clone()
	cfg.NextProtos = []string{DeviceALPN}
	cfg.MinVersion = tls.VersionTLS13
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	c := tls.Server(raw, cfg)
	if c.HandshakeContext(ctx) != nil || n.acceptTLS(c, via.ID, i.Peer) != nil {
		_ = raw.Close()
	}
}

func (n *Node) tunnel(parent context.Context, via, target Peer, generation uint64) error {
	start := time.Now()
	ctx, cancel := context.WithTimeout(parent, linkTimeout)
	defer cancel()
	c, err := n.relayControl(ctx, via)
	if err != nil {
		return err
	}
	invitation, err := relay.Connect(c, target.DeviceID)
	// Both control frames are complete. Do not wait for a TLS close-notify round trip.
	_ = c.NetConn().Close()
	if err != nil {
		return err
	}
	raw, err := n.socket(ctx, via, invitation)
	if err != nil {
		return err
	}
	return n.initiate(ctx, raw, target, generation, start, via.ID)
}

func (n *Node) fallback(ctx context.Context, p Peer, selected, excluded []string) *link {
	n.mu.Lock()
	if n.ctx.Err() != nil || n.members[p.ID] != p {
		n.mu.Unlock()
		return nil
	}
	if l := n.links[p.ID]; l != nil {
		n.mu.Unlock()
		return l
	}
	if done := n.tunnels[p.ID]; done != nil {
		n.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil
		case <-done:
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		return n.links[p.ID]
	}
	done := make(chan struct{})
	n.tunnels[p.ID] = done
	generation := n.generation
	n.mu.Unlock()
	defer func() { n.mu.Lock(); delete(n.tunnels, p.ID); close(done); n.mu.Unlock() }()
	for _, l := range n.relays(p.ID, selected, excluded) {
		if ctx.Err() != nil {
			break
		}
		err := n.tunnel(ctx, l.peer, p, generation)
		n.mu.Lock()
		established := n.links[p.ID]
		if n.members[p.ID] == p {
			if err == nil {
				n.paths[p.ID] = pathHint{via: l.peer.ID}
			} else {
				n.paths[p.ID] = pathHint{failed: l.peer.ID, retryAt: time.Now().Add(10 * time.Second)}
			}
		}
		n.mu.Unlock()
		if established != nil {
			if established.via != "" {
				slog.Info("relay selected", slog.String("peer_id", p.ID), slog.String("via", established.via), slog.String("transport", "relay"))
			}
			return established
		}
		if errors.Is(err, relay.ErrFull) {
			slog.Warn("relay capacity exhausted", slog.String("via", l.peer.ID), slog.String("error_code", "RELAY_FULL"))
		}
	}
	return nil
}

func (n *Node) dialRelay(ctx context.Context, p Peer) (net.Conn, error) {
	for _, addr := range n.addresses(p) {
		if raw, err := n.cfg.DialContext(ctx, "tcp", addr); err == nil {
			return raw, nil
		}
	}
	return nil, ErrRoute
}
