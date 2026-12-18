package mesh

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"io"
	"log/slog"
	"net"
	"time"

	"github.com/hashicorp/yamux"
)

func (n *Node) clientConfig(p Peer, proto string) *tls.Config {
	cfg := n.cfg.TLS().Clone()
	cfg.ServerName, _, _ = net.SplitHostPort(p.Address)
	cfg.NextProtos = []string{proto}
	cfg.MinVersion = tls.VersionTLS13
	return cfg
}

func (n *Node) connect(p Peer, generation uint64) error {
	err := ErrRoute
	tried := map[string]bool{}
	for len(tried) < 3 {
		addr := ""
		for _, candidate := range n.addresses(p) {
			if !tried[candidate] {
				addr = candidate
				break
			}
		}
		if addr == "" {
			break
		}
		tried[addr] = true
		start := time.Now()
		ctx, cancel := context.WithTimeout(n.ctx, linkTimeout)
		var raw net.Conn
		raw, err = n.cfg.DialContext(ctx, "tcp", addr)
		if err == nil {
			err = n.initiate(ctx, raw, p, generation, start, "")
		}
		cancel()
		if err == nil {
			return nil
		}
	}
	slog.Debug("direct connection failed", slog.String("peer_id", p.ID), slog.String("transport", "direct"))
	return err
}

func (n *Node) initiate(ctx context.Context, raw net.Conn, p Peer, generation uint64, start time.Time, via string) (err error) {
	proto, self, expected := DeviceALPN, n.deviceID(), p.DeviceID
	conn := tls.Client(raw, n.clientConfig(p, proto))
	accepted := false
	defer func() {
		if !accepted {
			_ = raw.Close()
		}
	}()
	deadline, _ := ctx.Deadline()
	_ = conn.SetDeadline(deadline)
	if err = conn.HandshakeContext(ctx); err != nil {
		return err
	}
	state := conn.ConnectionState()
	if state.NegotiatedProtocol != proto || !p.verified(state) {
		return ErrPeer
	}
	if err = writeID(conn, self); err != nil {
		return err
	}
	id, err := readID(conn)
	if err != nil || id != expected {
		return ErrPeer
	}
	err = n.attach(conn, p, true, generation, time.Since(start), via)
	accepted = err == nil
	return err
}

// AcceptTLS takes ownership only on success. The caller must have requested
// and verified a client certificate before dispatching to this method.
func (n *Node) AcceptTLS(conn *tls.Conn) error { return n.acceptTLS(conn, "", "") }
func (n *Node) acceptTLS(conn *tls.Conn, via, expected string) error {
	start := time.Now()
	n.mu.Lock()
	generation := n.generation
	cfg := n.cfg.TLS()
	n.mu.Unlock()
	state := conn.ConnectionState()
	if state.NegotiatedProtocol != DeviceALPN || state.Version < tls.VersionTLS13 {
		return ErrPeer
	}
	_ = conn.SetDeadline(start.Add(linkTimeout))
	id, err := readID(conn)
	if err != nil {
		return err
	}
	n.mu.Lock()
	p := n.byDeviceLocked(id)
	self := n.deviceID()
	allowed := n.routeAllowedLocked(p, via)
	n.mu.Unlock()
	if expected != "" && expected != p.DeviceID {
		return ErrPeer
	}
	if !allowed || !p.verified(state) || cfg.ClientCAs == nil {
		return ErrPeer
	}
	// The outer listener may have started its handshake with older roots.
	intermediates := x509.NewCertPool()
	for _, cert := range state.PeerCertificates[1:] {
		intermediates.AddCert(cert)
	}
	if _, err = state.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: cfg.ClientCAs, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		return ErrPeer
	}
	if err = writeID(conn, self); err != nil {
		return err
	}
	return n.attach(conn, p, false, generation, time.Since(start), via)
}

func (n *Node) attach(conn *tls.Conn, p Peer, outbound bool, generation uint64, rtt time.Duration, via string) error {
	_ = conn.SetDeadline(time.Time{})
	config := yamux.DefaultConfig()
	config.EnableKeepAlive = false // probe below also samples RTT
	config.KeepAliveInterval = 10 * time.Second
	config.AcceptBacklog = maxStreams
	config.MaxStreamWindowSize = 1 << 20
	config.ConnectionWriteTimeout = 5 * time.Second
	config.StreamOpenTimeout = 5 * time.Second
	config.StreamCloseTimeout = 5 * time.Second
	config.LogOutput = io.Discard
	n.mu.Lock()
	if n.ctx.Err() != nil || generation != n.generation || n.members[p.ID] != p || via != "" && !n.members[via].Relay || !n.routeAllowedLocked(p, via) {
		n.mu.Unlock()
		return ErrPeer
	}
	// When dials cross, keep the socket initiated by the smaller peer ID.
	old := n.links[p.ID]
	preferOutbound := n.deviceID() < p.DeviceID
	if old != nil && !old.IsClosed() && (old.via == "" && via != "" || (old.via == "") == (via == "") && (old.outbound == outbound || outbound != preferOutbound)) {
		n.mu.Unlock()
		return ErrRoute
	}
	makeSession := yamux.Server
	if outbound {
		makeSession = yamux.Client
	}
	session, err := makeSession(conn, config)
	if err != nil {
		n.mu.Unlock()
		return err
	}
	l := &link{via: via, Session: session, peer: p, outbound: outbound, rtt: rtt, slots: make(chan struct{}, maxStreams)}
	n.links[p.ID] = l
	delete(n.retries, p.ID)
	expiry := expires(conn.ConnectionState(), n.cfg.TLS())
	n.wg.Go(func() { n.probe(l, expiry) })
	n.wg.Go(func() { n.serve(l) })
	if via == "" && p.Relay && !n.anchor {
		n.wg.Go(func() { n.maintainRegistration(l) })
	}
	n.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	return nil
}

func (n *Node) serve(l *link) {
	defer func() {
		n.mu.Lock()
		if n.links[l.peer.ID] == l {
			delete(n.links, l.peer.ID)
			// Both endpoints may have traffic queued when a relay disappears.
			// Give the smaller Device ID the first reconnect attempt. Keep an
			// inbound-only endpoint reachable if this attempt cannot succeed.
			if n.deviceID() > l.peer.DeviceID {
				n.retries[l.peer.ID] = retry{after: time.Now().Add(linkTimeout)}
			} else {
				delete(n.retries, l.peer.ID)
			}
		}
		n.mu.Unlock()
		_ = l.Close()
		n.signal()
	}()
	for {
		raw, err := l.Accept()
		if err != nil {
			return
		}
		if !l.reserve() {
			_ = raw.Close()
			continue
		}
		c := &limitedConn{Conn: raw, link: l}
		select {
		case n.routing <- struct{}{}:
			n.wg.Go(func() { n.receive(l, c) })
		default:
			_ = c.Close()
		}
	}
}

func (n *Node) direct(ctx context.Context, p Peer) *link {
	n.mu.Lock()
	if n.members[p.ID] != p || !n.routeAllowedLocked(p, "") {
		n.mu.Unlock()
		return nil
	}
	n.wanted[p.ID] = true
	wait := n.startLocked(p)
	n.mu.Unlock()
	if wait != nil {
		select {
		case <-ctx.Done():
			return nil
		case <-n.ctx.Done():
			return nil
		case <-wait:
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.links[p.ID]
}

var _ net.Listener = (*Node)(nil)

func (n *Node) probe(l *link, expiry time.Time) {
	limit := time.AfterFunc(time.Until(expiry), func() { _ = l.Close() })
	defer limit.Stop()
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	for {
		rtt, err := l.Ping()
		if err != nil {
			_ = l.Close()
			return
		}
		n.mu.Lock()
		l.rtt = rtt
		n.mu.Unlock()
		select {
		case <-l.CloseChan():
			return
		case <-n.ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (p Peer) verified(s tls.ConnectionState) bool {
	if !s.HandshakeComplete || len(s.VerifiedChains) == 0 || len(s.PeerCertificates) == 0 {
		return false
	}
	hash := sha256.Sum256(s.PeerCertificates[0].RawSubjectPublicKeyInfo)
	return hex.EncodeToString(hash[:]) == p.Fingerprint && p.DeviceID == DeviceID(s.PeerCertificates[0].Raw)
}

// writeID writes a length-prefixed member identifier.
func writeID(w io.Writer, id string) error {
	if len(id) == 0 || len(id) > 255 {
		return ErrPeer
	}
	_, err := w.Write(append([]byte{byte(len(id))}, id...))
	return err
}

func readID(r io.Reader) (string, error) {
	var size [1]byte
	if _, err := io.ReadFull(r, size[:]); err != nil || size[0] == 0 {
		return "", ErrPeer
	}
	buf := make([]byte, size[0])
	_, err := io.ReadFull(r, buf)
	return string(buf), err
}

func expires(state tls.ConnectionState, cfg *tls.Config) time.Time {
	deadline := state.PeerCertificates[0].NotAfter
	for _, cert := range state.VerifiedChains[0] {
		if cert.NotAfter.Before(deadline) {
			deadline = cert.NotAfter
		}
	}
	if len(cfg.Certificates) > 0 {
		cert := cfg.Certificates[0]
		leaf := cert.Leaf
		if leaf == nil && len(cert.Certificate) > 0 {
			leaf, _ = x509.ParseCertificate(cert.Certificate[0])
		}
		if leaf != nil && leaf.NotAfter.Before(deadline) {
			deadline = leaf.NotAfter
		}
	}
	return deadline
}
