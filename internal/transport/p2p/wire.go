package p2p

import (
	"time"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/mesh"
	"xdts.io/mysql/internal/transport"
	transportv1alpha1 "xdts.io/mysql/proto/transport/v1alpha1"
)

func (a Authentication) toWire() *transportv1alpha1.Authentication {
	return &transportv1alpha1.Authentication{Id: a.ID, At: a.At, Nonce: a.Nonce, Digest: a.Digest, Signature: a.Signature}
}

func (token leaseToken) toWire() *transportv1alpha1.LeaseToken {
	if token == (leaseToken{}) {
		return nil
	}
	return &transportv1alpha1.LeaseToken{Name: token.Name, Id: token.ID, Generation: token.Generation}
}

func (identity peerIdentity) toWire() *transportv1alpha1.PeerIdentity {
	return &transportv1alpha1.PeerIdentity{Id: identity.ID, Session: identity.Session, Endpoint: identity.Endpoint, Secret: identity.Secret}
}

func (p Principal) toWire() *transportv1alpha1.Principal {
	out := &transportv1alpha1.Principal{Endpoint: p.Endpoint, Id: p.ID, Manager: p.Manager, Revision: p.Revision, Pipelines: p.Pipelines, SelectPipelines: p.SelectPipelines, LeasePipelines: p.LeasePipelines, LoadPipelines: p.LoadPipelines, PeerRoutes: p.PeerRoutes}
	if len(p.Authorities) > 0 {
		out.Authorities = make(map[string]string, len(p.Authorities))
		for pipeline, authority := range p.Authorities {
			out.Authorities[pipeline] = authority
		}
	}
	for _, grant := range p.Directory {
		out.Directory = append(out.Directory, grant.toWire())
	}
	return out
}

func (view *networkView) toWire() *transportv1alpha1.NetworkView {
	if view == nil {
		return nil
	}
	out := &transportv1alpha1.NetworkView{Version: view.Version, Self: view.Self.toWire()}
	out.Self.RelayPolicy, out.Self.Relays = view.Self.RelayPolicy, view.Self.Relays
	for _, p := range view.Members {
		out.Members = append(out.Members, &transportv1alpha1.MeshMember{ObservedAddress: p.Observed, RelayOnly: p.RelayOnly, RelayActive: p.Active, RelayCapacity: p.Capacity, DeviceId: p.DeviceID, Id: p.ID, Address: p.Address, Fingerprint: p.Fingerprint, Anchor: p.Anchor, Relay: p.Relay})
	}
	for _, peer := range view.Peers {
		out.Peers = append(out.Peers, &transportv1alpha1.NetworkPeer{Principal: peer.Principal.toWire(), Endpoint: peer.Endpoint, Certificate: peer.Certificate})
	}
	return out
}

// toWire leaves Certificate out: the server takes it from the connection.
func (r coordinateRequest) toWire() *transportv1alpha1.CoordinateRequest {
	out := &transportv1alpha1.CoordinateRequest{RelayOnly: r.RelayOnly, RelayActive: r.RelayActive, RelayCapacity: r.RelayCapacity, Action: r.Action, Session: r.Session, Endpoint: r.Endpoint, Secret: r.Secret, Queue: r.Queue, Keys: r.Keys, Route: r.Route, Digest: r.Digest, Size: r.Size, Lease: r.Lease.toWire(), Name: r.Name, Body: r.Body, Marker: r.Marker, Through: r.Through, Credential: r.Credential, Specs: specsToWire(r.Specs), After: r.After, PageBytes: r.PageBytes}
	for _, l := range r.Links {
		out.Links = append(out.Links, &transportv1alpha1.LinkObservation{PeerId: l.PeerID, Via: l.Via, Streams: l.Streams, RttUs: l.RTTMicros})
	}
	if len(r.Cursors) > 0 {
		out.Cursors = make(map[string]uint64, len(r.Cursors))
		for pipeline, cursor := range r.Cursors {
			out.Cursors[pipeline] = cursor
		}
	}
	return out
}

// toWire is the reply to a request that ended with err: the code of err alone when there
// is one, the response otherwise.
func (response coordinateResponse) toWire(err error) *transportv1alpha1.CoordinateReply {
	if err != nil {
		return &transportv1alpha1.CoordinateReply{Error: errorCode(err)}
	}
	return &transportv1alpha1.CoordinateReply{Error: response.Error, Network: response.Network.toWire(), Tickets: ticketsToWire(response.Tickets), Lease: response.Lease.toWire(), Owner: response.Owner, Records: recordsToWire(response.Records), Through: response.Through, Pending: response.Pending, Health: healthToWire(response.Health), More: response.More}
}

func (g Grant) toWire() *transportv1alpha1.CredentialGrant {
	return &transportv1alpha1.CredentialGrant{Certificate: g.Certificate, Ca: g.CA, Secret: g.Secret, NotAfter: g.NotAfter.Unix()}
}

func grantFromWire(m *transportv1alpha1.CredentialGrant) Grant {
	return Grant{Certificate: m.GetCertificate(), CA: m.GetCa(), Secret: m.GetSecret(), NotAfter: time.Unix(m.GetNotAfter(), 0)}
}

// decodeWire rejects malformed messages and unknown top-level fields.
func decodeWire(payload []byte, message proto.Message) error {
	if err := proto.Unmarshal(payload, message); err != nil {
		return errInvalid
	}
	if len(message.ProtoReflect().GetUnknown()) > 0 {
		return errInvalid
	}
	return nil
}

// authenticationFromWire leaves Certificate empty: the server fills it from the connection.
func authenticationFromWire(m *transportv1alpha1.Authentication) Authentication {
	return Authentication{ID: m.GetId(), At: m.GetAt(), Nonce: m.GetNonce(), Digest: m.GetDigest(), Signature: m.GetSignature()}
}

func leaseFromWire(m *transportv1alpha1.LeaseToken) leaseToken {
	return leaseToken{Name: m.GetName(), ID: m.GetId(), Generation: m.GetGeneration()}
}

func identityFromWire(m *transportv1alpha1.PeerIdentity) peerIdentity {
	return peerIdentity{ID: m.GetId(), Session: m.GetSession(), Endpoint: m.GetEndpoint(), Secret: m.GetSecret()}
}

func specsToWire(specs []transport.QueueSpec) []*transportv1alpha1.QueueSpec {
	if len(specs) == 0 {
		return nil
	}
	out := make([]*transportv1alpha1.QueueSpec, len(specs))
	for i, spec := range specs {
		out[i] = &transportv1alpha1.QueueSpec{Name: spec.Name, Keys: spec.Keys, Checkpoint: spec.Checkpoint}
	}
	return out
}

func specsFromWire(specs []*transportv1alpha1.QueueSpec) []transport.QueueSpec {
	if len(specs) == 0 {
		return nil
	}
	out := make([]transport.QueueSpec, len(specs))
	for i, spec := range specs {
		out[i] = transport.QueueSpec{Name: spec.GetName(), Keys: spec.GetKeys(), Checkpoint: spec.GetCheckpoint()}
	}
	return out
}

func healthToWire(health []transport.QueueHealth) []*transportv1alpha1.QueueHealth {
	if len(health) == 0 {
		return nil
	}
	out := make([]*transportv1alpha1.QueueHealth, len(health))
	for i, h := range health {
		out[i] = &transportv1alpha1.QueueHealth{Name: h.Name, Exists: h.Exists, Messages: int64(h.Messages), Consumers: int64(h.Consumers), Error: h.Error}
	}
	return out
}

func healthFromWire(health []*transportv1alpha1.QueueHealth) []transport.QueueHealth {
	if len(health) == 0 {
		return nil
	}
	out := make([]transport.QueueHealth, len(health))
	for i, h := range health {
		out[i] = transport.QueueHealth{Name: h.GetName(), Exists: h.GetExists(), Messages: int(h.GetMessages()), Consumers: int(h.GetConsumers()), Error: h.GetError()}
	}
	return out
}

func recordsToWire(records []controlRecord) []*transportv1alpha1.ControlRecord {
	if len(records) == 0 {
		return nil
	}
	out := make([]*transportv1alpha1.ControlRecord, len(records))
	for i, record := range records {
		out[i] = &transportv1alpha1.ControlRecord{Sequence: record.Sequence, Pipeline: record.Pipeline, Body: record.Body}
	}
	return out
}

func recordsFromWire(records []*transportv1alpha1.ControlRecord) []controlRecord {
	if len(records) == 0 {
		return nil
	}
	out := make([]controlRecord, len(records))
	for i, record := range records {
		out[i] = controlRecord{Sequence: record.GetSequence(), Pipeline: record.GetPipeline(), Body: record.GetBody()}
	}
	return out
}

func ticketsToWire(tickets []signedTicket) []*transportv1alpha1.SignedTicket {
	if len(tickets) == 0 {
		return nil
	}
	out := make([]*transportv1alpha1.SignedTicket, len(tickets))
	for i, ticket := range tickets {
		out[i] = &transportv1alpha1.SignedTicket{Endpoint: ticket.Endpoint, Certificate: ticket.Certificate, Ticket: ticket.Ticket}
	}
	return out
}

func ticketsFromWire(tickets []*transportv1alpha1.SignedTicket) []signedTicket {
	if len(tickets) == 0 {
		return nil
	}
	out := make([]signedTicket, len(tickets))
	for i, ticket := range tickets {
		out[i] = signedTicket{Endpoint: ticket.GetEndpoint(), Certificate: ticket.GetCertificate(), Ticket: ticket.GetTicket()}
	}
	return out
}

func principalFromWire(m *transportv1alpha1.Principal) Principal {
	p := Principal{Endpoint: m.GetEndpoint(), ID: m.GetId(), Manager: m.GetManager(), Revision: m.GetRevision(), Pipelines: m.GetPipelines(), SelectPipelines: m.GetSelectPipelines(), LeasePipelines: m.GetLeasePipelines(), LoadPipelines: m.GetLoadPipelines(), PeerRoutes: m.GetPeerRoutes()}
	if len(m.GetAuthorities()) > 0 {
		p.Authorities = make(map[string]string, len(m.GetAuthorities()))
		for pipeline, authority := range m.GetAuthorities() {
			p.Authorities[pipeline] = authority
		}
	}
	for _, grant := range m.GetDirectory() {
		p.Directory = append(p.Directory, principalFromWire(grant))
	}
	return p
}

func networkFromWire(m *transportv1alpha1.NetworkView) *networkView {
	if m == nil {
		return nil
	}
	view := &networkView{Version: m.GetVersion(), Self: principalFromWire(m.GetSelf())}
	view.Self.RelayPolicy, view.Self.Relays = m.GetSelf().GetRelayPolicy(), m.GetSelf().GetRelays()
	for _, p := range m.GetMembers() {
		view.Members = append(view.Members, mesh.Peer{Observed: p.GetObservedAddress(), RelayOnly: p.GetRelayOnly(), Active: p.GetRelayActive(), Capacity: p.GetRelayCapacity(), DeviceID: p.GetDeviceId(), ID: p.GetId(), Address: p.GetAddress(), Fingerprint: p.GetFingerprint(), Anchor: p.GetAnchor(), Relay: p.GetRelay()})
	}
	for _, peer := range m.GetPeers() {
		view.Peers = append(view.Peers, networkPeer{Principal: principalFromWire(peer.GetPrincipal()), Endpoint: peer.GetEndpoint(), Certificate: peer.GetCertificate()})
	}
	return view
}

func requestFromWire(m *transportv1alpha1.CoordinateRequest) coordinateRequest {
	r := coordinateRequest{RelayOnly: m.GetRelayOnly(), RelayActive: m.GetRelayActive(), RelayCapacity: m.GetRelayCapacity(), Action: m.GetAction(), Session: m.GetSession(), Endpoint: m.GetEndpoint(), Secret: m.GetSecret(), Queue: m.GetQueue(), Keys: m.GetKeys(), Route: m.GetRoute(), Digest: m.GetDigest(), Size: m.GetSize(), Lease: leaseFromWire(m.GetLease()), Name: m.GetName(), Body: m.GetBody(), Marker: m.GetMarker(), Through: m.GetThrough(), Credential: m.GetCredential(), Specs: specsFromWire(m.GetSpecs()), After: m.GetAfter(), PageBytes: m.GetPageBytes()}
	if len(m.GetLinks()) <= maxReportedLinks {
		for _, l := range m.GetLinks() {
			r.Links = append(r.Links, mesh.LinkObservation{PeerID: l.GetPeerId(), Via: l.GetVia(), Streams: l.GetStreams(), RTTMicros: l.GetRttUs()})
		}
	}
	if len(m.GetCursors()) > 0 {
		r.Cursors = make(map[string]uint64, len(m.GetCursors()))
		for pipeline, cursor := range m.GetCursors() {
			r.Cursors[pipeline] = cursor
		}
	}
	return r
}

func replyFromWire(m *transportv1alpha1.CoordinateReply) coordinateResponse {
	return coordinateResponse{Error: m.GetError(), Network: networkFromWire(m.GetNetwork()), Tickets: ticketsFromWire(m.GetTickets()), Lease: leaseFromWire(m.GetLease()), Owner: m.GetOwner(), Records: recordsFromWire(m.GetRecords()), Through: m.GetThrough(), Pending: m.GetPending(), Health: healthFromWire(m.GetHealth()), More: m.GetMore()}
}
