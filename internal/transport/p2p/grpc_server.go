package p2p

import (
	"context"
	"crypto/x509"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"xdts.io/mysql/internal/mesh"
	transportv1alpha1 "xdts.io/mysql/proto/transport/v1alpha1"
)

const (
	// maxRPCMetadata bounds the JSON header of a report batch, which carries the sequence and
	// size of each envelope in it.
	maxRPCMetadata = 16 << 10
	// maxRPCReply bounds a coordination reply and a network view: the control journal is read
	// in pages so that one reply stays within it.
	maxRPCReply = 16 << 20
	// deliverChunkBytes is the most body a delivery frame carries. A delivery is streamed in
	// chunks so the body is written to disk as it arrives, never held whole in memory.
	deliverChunkBytes = 1 << 20
	// clientMaxSendSize is the largest message a peer sends: a report batch whose one envelope
	// is as large as a message may be, with its header.
	clientMaxSendSize = maxReportBatch + maxRPCMetadata
	// controlsFeedInterval is how long a control feed waits for something to push when nothing
	// wakes it: it renews the registration of its reader and looks at the journal again.
	controlsFeedInterval = renewInterval
	// controlsMinGap is the least time between the starts of two turns that read a control journal
	// for one reader. A turn is a commit on the authority, and another on the reader when it has
	// something to apply, so a journal that grows at the pace of the batches of a pipeline would cost
	// the Nodes a commit or two for each batch, and take from the data that they carry. What is
	// appended or acknowledged in the gap is served by the turn after it, in one page. A turn after a
	// quiet time is not delayed: the first append is pushed at once.
	controlsMinGap = 100 * time.Millisecond
)

// newPeerServer builds the gRPC server of one peer: mutual TLS inside the connection budget, the
// receive size of its role, the lifetime check of each call, and the Peer service bound to the
// bus.
func (b *Bus) newPeerServer() *grpc.Server {
	b.sessions = newSessionManager(b.ctx)
	server := grpc.NewServer(
		grpc.ForceServerCodecV2(sessionCodec{CodecV2: encoding.GetCodecV2("proto")}),
		grpc.Creds(serverCredentials{bus: b}),
		grpc.ConnectionTimeout(b.config.handshakeWindow()),
		grpc.MaxRecvMsgSize(serverMaxReceiveSize(b.principal.Manager)),
		grpc.MaxSendMsgSize(maxRPCReply+deliverChunkBytes),
		grpc.MaxConcurrentStreams(256),
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: time.Minute, Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
		grpc.WaitForHandlers(true),
		grpc.StreamInterceptor(b.streamLifetime),
	)
	if b.config.relayOnly {
		return server
	}
	transportv1alpha1.RegisterPeerServer(server, &peerService{bus: b})
	transportv1alpha1.RegisterPeerSessionServer(server, &sessionService{bus: b})
	return server
}

// checkPeer refuses a call on a connection whose peer is no longer one that this peer accepts:
// its certificates must still be within their validity, and still lead to an authority of the
// material in use. A handshake checks both once, and a busy connection may outlive the certificate
// that it was made with, or the authority that vouched for it; each call and each turn of a push
// stream looks again, as the handshake that each call had before the connections were shared did.
func (b *Bus) checkPeer(ctx context.Context) error {
	info, ok := peer.FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing peer")
	}
	tlsInfo, ok := info.AuthInfo.(credentials.TLSInfo)
	if !ok || !validTLSLifetime(tlsInfo.State, b.local.leaf()) || !b.local.trusts(tlsInfo.State, x509.ExtKeyUsageClientAuth) {
		return status.Error(codes.Unauthenticated, "P2P certificate is not valid now")
	}
	// Standalone TLS is used by Manager bootstrap. Business RPCs on a node
	// with a required relay must enter through the mesh's route checks.
	if b.mesh != nil && tlsInfo.State.NegotiatedProtocol != mesh.StreamALPN && b.mesh.RequiresRelay() &&
		(b.network == nil || !b.network.managerCertificate(certificateID(tlsInfo.State.PeerCertificates[0]))) {
		return status.Error(codes.PermissionDenied, "P2P relay required")
	}
	return nil
}

func (b *Bus) streamLifetime(server any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if err := b.checkPeer(stream.Context()); err != nil {
		return err
	}
	return handler(server, stream)
}

// stopRPC stops serving: new connections are refused, and the connections that are held, with
// the calls on them, are closed. It returns when the server has.
func (b *Bus) stopRPC() {
	if b.sessions != nil {
		b.sessions.close()
	}
	for _, connection := range b.connections.drain() {
		_ = connection.Close()
	}
	b.server.Stop()
	<-b.serveDone
}

// serverMaxReceiveSize is the largest single message a peer in this role accepts. A Manager
// receives report batches; a Node receives coordination requests that may carry a network view,
// and delivery frames.
func serverMaxReceiveSize(manager bool) int {
	if manager {
		return clientMaxSendSize
	}
	return maxRPCReply + deliverChunkBytes
}

// newTrackedListener opens the role's TCP listener and counts its connections in the table, so
// that the connection budgets apply before the gRPC server handles a connection.
func newTrackedListener(address string, connections *connectionTable[*trackedConn]) (*trackedListener, error) {
	raw, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	return &trackedListener{Listener: raw, connections: connections}, nil
}
