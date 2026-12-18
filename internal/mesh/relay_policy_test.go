package mesh

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"xdts.io/mysql/internal/manager/pki"
	"xdts.io/mysql/internal/relay"
)

func TestRelayPolicyRoutes(t *testing.T) {
	issuer := newMeshTestIssuer(t)
	for _, tc := range []struct {
		name         string
		policy       string
		relays       []string
		targetRelays []string
		wantVia      string
	}{
		{name: "auto uses available direct link"},
		{name: "prefer uses specified relay", policy: RelayPrefer, relays: []string{"chosen"}, wantVia: "chosen"},
		{name: "prefer falls back to direct", policy: RelayPrefer, relays: []string{"offline"}},
		{name: "required uses specified relay", policy: RelayRequired, relays: []string{"chosen"}, wantVia: "chosen"},
		{name: "required uses configured order", policy: RelayRequired, relays: []string{"other", "chosen"}, wantVia: "other"},
		{name: "required retries through shared relay", policy: RelayRequired, relays: []string{"other", "chosen"}, targetRelays: []string{"chosen"}, wantVia: "chosen"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := startMeshTestPeer(t, issuer, "source", false, tc.policy, tc.relays)
			var targetPolicy string
			if len(tc.targetRelays) != 0 {
				targetPolicy = RelayRequired
			}
			target := startMeshTestPeer(t, issuer, "target", false, targetPolicy, tc.targetRelays)
			chosen := startMeshTestPeer(t, issuer, "chosen", true, "", nil)
			other := startMeshTestPeer(t, issuer, "other", true, "", nil)
			publishMeshTestDirectory(t, source, target, chosen, other)
			if tc.wantVia != "" {
				waitForRelayRegistrations(t, chosen.node, 2)
				waitForRelayRegistrations(t, other.node, 2)
			}

			verifyMeshStream(t, source, target, tc.wantVia)
		})
	}
}

func TestRequiredRelayDoesNotFallBack(t *testing.T) {
	issuer := newMeshTestIssuer(t)
	source := startMeshTestPeer(t, issuer, "source", false, RelayRequired, []string{"offline"})
	target := startMeshTestPeer(t, issuer, "target", false, "", nil)
	other := startMeshTestPeer(t, issuer, "other", true, "", nil)
	publishMeshTestDirectory(t, source, target, other)
	waitForRelayRegistrations(t, other.node, 2)

	// The unrestricted peer and an alternative relay are both reachable.
	// Neither an outbound dial nor an incoming direct dial may bypass the policy.
	for _, peers := range [][2]*meshTestPeer{{source, target}, {target, source}} {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		conn, err := peers[0].node.DialPeer(ctx, peers[1].ID)
		cancel()
		if err == nil {
			_ = conn.Close()
			t.Fatalf("%s reached %s via %q with the required relay offline", peers[0].ID, peers[1].ID, conn.(*Conn).Via())
		}
	}
}

func TestRequiredRelayRejectsNonDedicatedRelay(t *testing.T) {
	issuer := newMeshTestIssuer(t)
	source := startMeshTestPeer(t, issuer, "source", false, RelayRequired, []string{"manager"})
	target := startMeshTestPeer(t, issuer, "target", false, "", nil)
	manager := startMeshTestPeer(t, issuer, "manager", true, "", nil)
	manager.RelayOnly = false
	publishMeshTestDirectory(t, source, target, manager)
	waitForRelayRegistrations(t, manager.node, 2)
	verifyMeshStream(t, source, manager, "")

	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	conn, err := source.node.DialPeer(ctx, target.ID)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("policy used non-dedicated relay %q", conn.(*Conn).Via())
	}
}

func TestRequiredRelayRetiresDirectLinkOnPolicyChange(t *testing.T) {
	issuer := newMeshTestIssuer(t)
	source := startMeshTestPeer(t, issuer, "source", false, "", nil)
	target := startMeshTestPeer(t, issuer, "target", false, "", nil)
	chosen := startMeshTestPeer(t, issuer, "chosen", true, "", nil)
	peers := publishMeshTestDirectory(t, source, target, chosen)
	waitForRelayRegistrations(t, chosen.node, 2)
	client, server := openMeshTestStream(t, source, target, "")
	defer client.Close()
	defer server.Close()
	source.node.mu.Lock()
	direct := source.node.links[target.ID]
	source.node.mu.Unlock()
	if direct == nil {
		t.Fatal("direct link missing before policy change")
	}

	if err := source.node.UpdateWithRelayPolicy(1, peers, RelayRequired, []string{chosen.ID}); err != nil {
		t.Fatal(err)
	}
	if !direct.IsClosed() {
		t.Fatal("direct link stayed open after policy change")
	}
	verifyMeshStream(t, source, target, chosen.ID)
}

func TestPreferredRelayReselectsOnPolicyChange(t *testing.T) {
	issuer := newMeshTestIssuer(t)
	source := startMeshTestPeer(t, issuer, "source", false, "", nil)
	target := startMeshTestPeer(t, issuer, "target", false, RelayPrefer, []string{"chosen"})
	chosen := startMeshTestPeer(t, issuer, "chosen", true, "", nil)
	peers := publishMeshTestDirectory(t, source, target, chosen)
	waitForRelayRegistrations(t, chosen.node, 2)
	verifyMeshStream(t, source, target, "")
	source.node.mu.Lock()
	direct := source.node.links[target.ID]
	source.node.mu.Unlock()
	if direct == nil {
		t.Fatal("direct link missing before policy change")
	}
	if err := source.node.UpdateWithRelayPolicy(2, peers, RelayPrefer, []string{"offline"}); err != nil {
		t.Fatal(err)
	}
	if direct.IsClosed() {
		t.Fatal("direct link closed without a reachable preferred relay")
	}
	if err := source.node.UpdateWithRelayPolicy(3, peers, RelayPrefer, []string{chosen.ID}); err != nil {
		t.Fatal(err)
	}
	if !direct.IsClosed() {
		t.Fatal("direct link stayed open after a reachable relay was preferred")
	}

	// Wait for the other end to observe the close before inviting it through the relay.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for {
		target.node.mu.Lock()
		remaining := target.node.links[source.ID]
		target.node.mu.Unlock()
		if remaining == nil {
			break
		}
		select {
		case <-poll.C:
		case <-ctx.Done():
			t.Fatal("target retained the closed direct link")
		}
	}
	verifyMeshStream(t, source, target, chosen.ID)
	source.node.mu.Lock()
	relayed := source.node.links[target.ID]
	source.node.mu.Unlock()
	if err := source.node.UpdateWithRelayPolicy(4, peers, RelayPrefer, []string{chosen.ID}); err != nil {
		t.Fatal(err)
	}
	if relayed == nil || relayed.IsClosed() {
		t.Fatal("unchanged relay policy retired the established route")
	}
}

type meshTestPeer struct {
	Peer
	node *Node
}

func newMeshTestIssuer(t *testing.T) *pki.Issuer {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "identity")
	if err := pki.EnsureManager(dir, "tls://127.0.0.1:1"); err != nil {
		t.Fatal(err)
	}
	issuer, err := pki.Open(filepath.Join(dir, "ca.crt"), filepath.Join(dir, "ca.key"))
	if err != nil {
		t.Fatal(err)
	}
	return issuer
}

func startMeshTestPeer(t *testing.T, issuer *pki.Issuer, id string, isRelay bool, policy string, relays []string) *meshTestPeer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	t.Cleanup(func() { _ = listener.Close() })
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	credential, err := issuer.Sign(id, "tls://"+address, public, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	certificate, _ := pem.Decode([]byte(credential.Certificate))
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(credential.CA)) {
		t.Fatal("cannot load test CA")
	}
	config := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{certificate.Bytes}, PrivateKey: private}},
		RootCAs:      roots,
		ClientCAs:    roots,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{DeviceALPN, relay.ALPN},
	}
	node := New(Config{ID: id, Relay: isRelay, TLS: func() *tls.Config { return config }, RelayPolicy: policy, Relays: relays})
	var workers sync.WaitGroup
	workers.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			workers.Go(func() { serveMeshTestConnection(node, config, conn) })
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		_ = node.Close()
		workers.Wait()
	})
	return &meshTestPeer{node: node, Peer: Peer{
		ID: id, Address: address, DeviceID: DeviceID(certificate.Bytes), Fingerprint: credential.Fingerprint(),
		Relay: isRelay, RelayOnly: isRelay, Anchor: isRelay,
	}}
}

type meshTestConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c meshTestConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

func serveMeshTestConnection(node *Node, config *tls.Config, conn net.Conn) {
	var err error
	defer func() {
		if err != nil {
			_ = conn.Close()
		}
	}()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	wire := meshTestConn{Conn: conn, reader: bufio.NewReader(conn)}
	first, err := wire.reader.Peek(1)
	if err != nil {
		return
	}
	if first[0] == relay.SessionByte {
		err = node.AcceptSession(wire, func(string) bool { return true })
		return
	}
	secured := tls.Server(wire, config)
	if err = secured.Handshake(); err != nil {
		return
	}
	if secured.ConnectionState().NegotiatedProtocol == relay.ALPN {
		err = node.AcceptRelay(secured)
		return
	}
	err = node.AcceptTLS(secured)
}

func publishMeshTestDirectory(t *testing.T, nodes ...*meshTestPeer) []Peer {
	t.Helper()
	peers := make([]Peer, len(nodes))
	for i, node := range nodes {
		peers[i] = node.Peer
	}
	for _, node := range nodes {
		if err := node.node.Update(1, peers); err != nil {
			t.Fatal(err)
		}
	}
	return peers
}

func waitForRelayRegistrations(t *testing.T, node *Node, count int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for node.MeshLoad().Permanent < count {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("relay registrations = %d, want at least %d", node.MeshLoad().Permanent, count)
		}
	}
}

func verifyMeshStream(t *testing.T, source, target *meshTestPeer, via string) {
	t.Helper()
	client, server := openMeshTestStream(t, source, target, via)
	defer client.Close()
	defer server.Close()
	deadline := time.Now().Add(time.Second)
	_ = client.SetWriteDeadline(deadline)
	_ = server.SetReadDeadline(deadline)
	if _, err := io.WriteString(client, "test payload"); err != nil {
		t.Fatal(err)
	}
	var payload [len("test payload")]byte
	if _, err := io.ReadFull(server, payload[:]); err != nil || string(payload[:]) != "test payload" {
		t.Fatalf("target received %q, error %v", payload, err)
	}
}

func openMeshTestStream(t *testing.T, source, target *meshTestPeer, via string) (*Conn, *Conn) {
	t.Helper()
	accepted := make(chan net.Conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	go func() {
		conn, err := target.node.Accept()
		if err != nil {
			return
		}
		select {
		case accepted <- conn:
		case <-ctx.Done():
			_ = conn.Close()
		}
	}()
	client, err := source.node.DialPeer(ctx, target.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got := client.(*Conn).Via(); got != via {
		_ = client.Close()
		t.Fatalf("outbound route via %q, want %q", got, via)
	}
	var server net.Conn
	select {
	case server = <-accepted:
	case <-ctx.Done():
		_ = client.Close()
		t.Fatal("target did not accept stream")
	}
	if got := server.(*Conn).Via(); got != via {
		_ = client.Close()
		_ = server.Close()
		t.Fatalf("inbound route via %q, want %q", got, via)
	}
	return client.(*Conn), server.(*Conn)
}
