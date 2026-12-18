package p2p

import (
	"xdts.io/mysql/internal/mesh"
	"xdts.io/mysql/internal/transport"
)

// Principal is an independently owned authorization snapshot from the Manager.
type Principal struct {
	ObservedAddress string            `json:"observed_address,omitempty"`
	RelayOnly       bool              `json:"relay_only,omitempty"`
	RelayActive     uint32            `json:"relay_active,omitempty"`
	RelayCapacity   uint32            `json:"relay_capacity,omitempty"`
	DeviceID        string            `json:"device_id,omitempty"`
	Relay           bool              `json:"relay,omitempty"`
	RelayPolicy     string            `json:"relay_policy,omitempty"`
	Relays          []string          `json:"relays,omitempty"`
	Endpoint        string            `json:"endpoint,omitempty"`
	ID              string            `json:"id"`
	Manager         bool              `json:"manager"`
	Revision        uint64            `json:"revision"`
	Authorities     map[string]string `json:"authorities,omitempty"`
	Directory       []Principal       `json:"directory,omitempty"`
	Pipelines       []string          `json:"pipelines"`
	SelectPipelines []string          `json:"select_pipelines"`
	LeasePipelines  []string          `json:"lease_pipelines"`
	LoadPipelines   []string          `json:"load_pipelines"`
	PeerRoutes      []string          `json:"peer_routes"`
	// Certificate is the fingerprint of the public key of the certificate that the Manager issued to
	// the peer, and so the only key that is accepted as the peer's. It travels in the JSON between
	// the Manager owner and its bus, and never leaves the coordinator: it is not on the wire.
	Certificate string `json:"certificate,omitempty"`
}

type leaseToken struct {
	Name       string `json:"name"`
	ID         string `json:"id"`
	Generation uint64 `json:"generation"`
}

type coordinateRequest struct {
	Links         []mesh.LinkObservation `json:"links,omitempty"`
	RelayOnly     bool                   `json:"relay_only,omitempty"`
	RelayActive   uint32                 `json:"relay_active,omitempty"`
	RelayCapacity uint32                 `json:"relay_capacity,omitempty"`
	Certificate   string                 `json:"-"`
	Action        string                 `json:"action"`
	Session       string                 `json:"session"`
	Endpoint      string                 `json:"endpoint,omitempty"`
	Secret        string                 `json:"secret,omitempty"`
	Queue         string                 `json:"queue,omitempty"`
	Keys          []string               `json:"keys,omitempty"`
	Route         string                 `json:"route,omitempty"`
	Digest        string                 `json:"digest,omitempty"`
	Size          int64                  `json:"size,omitempty"`
	Lease         leaseToken             `json:"lease"`
	Name          string                 `json:"name,omitempty"`
	Body          []byte                 `json:"body,omitempty"`
	Marker        []byte                 `json:"marker,omitempty"`
	Through       uint64                 `json:"through,omitempty"`
	Cursors       map[string]uint64      `json:"cursors,omitempty"`
	Credential    string                 `json:"credential,omitempty"`
	Specs         []transport.QueueSpec  `json:"specs,omitempty"`
	// Recovery requests specify a positive page budget and the last sequence read.
	After     uint64 `json:"after,omitempty"`
	PageBytes int64  `json:"page_bytes,omitempty"`
}

type coordinateResponse struct {
	ReportAck *ReportAck              `json:"report_ack,omitempty"`
	Network   *networkView            `json:"network,omitempty"`
	Error     string                  `json:"error,omitempty"`
	Tickets   []signedTicket          `json:"tickets,omitempty"`
	Lease     leaseToken              `json:"lease"`
	Owner     bool                    `json:"owner,omitempty"`
	Records   []controlRecord         `json:"records,omitempty"`
	Through   uint64                  `json:"through,omitempty"`
	Pending   bool                    `json:"pending,omitempty"`
	Health    []transport.QueueHealth `json:"health,omitempty"`
	// More says that a paged "recover" has records beyond this page; Through is then
	// the sequence of the last record in the page, where the next page starts.
	More bool `json:"more,omitempty"`
}

type controlRecord struct {
	Sequence uint64 `json:"sequence"`
	Pipeline string `json:"pipeline"`
	Body     []byte `json:"body"`
}

type deliveryTicket struct {
	Sender string `json:"sender"`
	// Certificate is the fingerprint of the public key of the certificate that the sender connected
	// with when it asked for the ticket. A ticket is for that connection: whoever else holds it
	// cannot deliver with it.
	Certificate string     `json:"certificate,omitempty"`
	Receiver    string     `json:"receiver"`
	Session     string     `json:"session"`
	Queue       string     `json:"queue"`
	Route       string     `json:"route"`
	Digest      string     `json:"digest"`
	Size        int64      `json:"size"`
	Expires     int64      `json:"expires"`
	Fence       leaseToken `json:"fence"`
	SourceLease leaseToken `json:"source_lease"`
}

type signedTicket struct {
	Endpoint    string `json:"endpoint"`
	Certificate string `json:"certificate,omitempty"`
	Ticket      string `json:"ticket"`
}

type peerIdentity struct {
	ID       string `json:"id"`
	Session  string `json:"session"`
	Endpoint string `json:"endpoint"`
	Secret   string `json:"secret"`
}

type networkPeer struct {
	Principal   Principal `json:"principal"`
	Endpoint    string    `json:"endpoint"`
	Certificate string    `json:"certificate"`
}

type networkView struct {
	Members []mesh.Peer   `json:"members"`
	Version uint64        `json:"version"`
	Self    Principal     `json:"self"`
	Peers   []networkPeer `json:"peers"`
}
