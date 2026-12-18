package p2p

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"xdts.io/mysql/internal/manager/pki"
	"xdts.io/mysql/internal/mesh"
)

func TestRequiredRelayRejectsStandaloneNodeRPC(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "identity")
	const endpoint = "tls://127.0.0.1:2088"
	if err := pki.EnsureManager(dir, endpoint); err != nil {
		t.Fatal(err)
	}
	manager, err := tls.LoadX509KeyPair(filepath.Join(dir, "manager.crt"), filepath.Join(dir, "manager.key"))
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := pki.Open(filepath.Join(dir, "ca.crt"), filepath.Join(dir, "ca.key"))
	if err != nil {
		t.Fatal(err)
	}
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	issued, err := issuer.Sign("node", endpoint, public, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode([]byte(issued.Certificate))
	node, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(issued.CA)) {
		t.Fatal("cannot load test CA")
	}
	caBlock, _ := pem.Decode([]byte(issued.CA))
	ca, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	config := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{node.Raw}, PrivateKey: private, Leaf: node}},
		ClientCAs:    roots,
	}
	local := newLocalTLS(&tlsMaterial{config: config})
	directory, err := newPeerDirectory(networkView{Peers: []networkPeer{{
		Principal:   Principal{ID: "manager", Manager: true},
		Endpoint:    endpoint,
		Certificate: certificateID(manager.Leaf),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	bus := &Bus{
		local:   local,
		mesh:    mesh.New(mesh.Config{ID: "node", TLS: local.config, RelayPolicy: mesh.RelayRequired, Relays: []string{"relay"}}),
		network: &peerNetwork{directory: directory},
	}
	t.Cleanup(func() { _ = bus.mesh.Close() })

	for _, tc := range []struct {
		name     string
		protocol string
		remote   *x509.Certificate
		want     codes.Code
	}{
		{"direct node", "h2", node, codes.PermissionDenied},
		{"direct manager", "h2", manager.Leaf, codes.OK},
		{"node through mesh", mesh.StreamALPN, node, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := tls.ConnectionState{
				NegotiatedProtocol: tc.protocol,
				PeerCertificates:   []*x509.Certificate{tc.remote},
				VerifiedChains:     [][]*x509.Certificate{{tc.remote, ca}},
			}
			ctx := peer.NewContext(t.Context(), &peer.Peer{AuthInfo: credentials.TLSInfo{State: state}})
			if err := bus.checkPeer(ctx); status.Code(err) != tc.want {
				t.Fatalf("checkPeer returned %v, want %s", err, tc.want)
			}
		})
	}
}
