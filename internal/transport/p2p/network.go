package p2p

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"maps"
	"net/url"
	"slices"
	"sync"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"xdts.io/mysql/internal/mesh"
	metav1 "xdts.io/mysql/proto/meta/v1"
)

// peerNetwork owns the last durable Manager authorization snapshot. It only
// publishes a replacement after SQLite commits; readers get independent values.
type peerNetwork struct {
	publish         func(peerDirectory)
	db              database
	id, certificate string
	lock            sync.RWMutex
	directory       peerDirectory
	ready           bool
}

// network lists managers with unexpired leases and nodes with an issued key.
// All members support discovery. Business routes are limited to related peers.
func (c *Coordinator) network(tx *gorm.DB, now int64, self Principal, out *coordinateResponse) error {
	grants := make(map[string]Principal, len(self.Directory))
	for _, grant := range self.Directory {
		grants[grant.ID] = grant
	}
	self.Directory = nil
	self.Certificate = ""
	view := &networkView{Self: self}
	var version directoryVersionRow
	if err := tx.First(&version, "id = ?", 1).Error; err != nil {
		return err
	}
	view.Version = version.Version
	var rows []peerRow
	if err := tx.Find(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		if len(row.Certificate) != 64 || !validEndpoint(row.Endpoint) {
			continue
		}
		var principal Principal
		if json.Unmarshal(row.Profile, &principal) != nil || principal.ID != row.ID {
			return errors.New("invalid persisted P2P peer profile")
		}
		if principal.Manager && (row.Expires <= now || principal.DeviceID == "") {
			continue
		}
		if !principal.Manager {
			grant, ok := grants[principal.ID]
			if !ok || grant.Certificate == "" || grant.Certificate != row.Certificate {
				continue
			}
			if principal.RelayOnly && row.Expires <= now {
				continue
			}
			grant.ObservedAddress = principal.ObservedAddress
			grant.RelayOnly = principal.RelayOnly && grant.Relay
			grant.RelayActive, grant.RelayCapacity = principal.RelayActive, principal.RelayCapacity
			grant.Certificate = ""
			principal = grant
		}
		u, _ := url.Parse(row.Endpoint)
		view.Members = append(view.Members, mesh.Peer{Observed: principal.ObservedAddress, RelayOnly: principal.RelayOnly, Active: principal.RelayActive, Capacity: principal.RelayCapacity, DeviceID: principal.DeviceID, ID: principal.ID, Address: u.Host, Fingerprint: row.Certificate, Anchor: principal.Manager || principal.RelayOnly, Relay: principal.Manager || principal.Relay})
		if principal.RelayOnly && principal.ID != self.ID {
			continue
		}
		related := self.Manager || principal.Manager || principal.ID == self.ID
		for _, pipeline := range self.Pipelines {
			if slices.Contains(principal.Pipelines, pipeline) {
				related = true
			}
		}
		if related {
			view.Peers = append(view.Peers, networkPeer{Principal: principal, Endpoint: row.Endpoint, Certificate: row.Certificate})
		}
	}
	out.Network = view
	return nil
}

func (n *peerNetwork) validate(view networkView) error {
	if view.Self.ID != n.id || view.Self.Manager || !metav1.ValidID(view.Self.ID) {
		return errForbidden
	}
	if err := mesh.ValidateRelayPolicy(n.id, view.Self.RelayPolicy, view.Self.Relays); err != nil {
		return errInvalid
	}
	seen := map[string]bool{}
	for _, peer := range view.Peers {
		if !peer.valid() || seen[peer.Principal.ID] {
			return errInvalid
		}
		seen[peer.Principal.ID] = true
		if peer.Principal.ID == n.id && peer.Certificate != n.certificate {
			return errForbidden
		}
	}
	for _, pipeline := range view.Self.Pipelines {
		if !metav1.ValidID(pipeline) || !metav1.ValidID(view.Self.Authorities[pipeline]) {
			return errInvalid
		}
	}
	return nil
}

func (n *peerNetwork) install(ctx context.Context, view networkView) error {
	if err := n.validate(view); err != nil {
		return err
	}
	directory, err := newPeerDirectory(view)
	if err != nil {
		return err
	}
	body, err := json.Marshal(directory.view)
	if err != nil {
		return err
	}
	n.lock.Lock()
	defer n.lock.Unlock()
	if n.ready && directory.view.Self.Revision < n.directory.view.Self.Revision {
		return errForbidden
	}
	if n.ready && directory.view.Version < n.directory.view.Version {
		return errForbidden
	}
	if err := n.db.WithORM(ctx, func(tx *gorm.DB) error {
		return tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&networkRow{ID: n.id, Certificate: n.certificate, Body: body}).Error
	}); err != nil {
		return err
	}
	n.directory, n.ready = directory, true
	if n.publish != nil {
		n.publish(directory)
	}
	return nil
}

func (n *peerNetwork) initialized() bool {
	n.lock.RLock()
	defer n.lock.RUnlock()
	return n.ready
}

func (n *peerNetwork) managerCertificate(certificate string) bool {
	n.lock.RLock()
	defer n.lock.RUnlock()
	return n.directory.managerCertificate(certificate)
}

func (b *Bus) targetNetwork(ctx context.Context, id string) (*networkView, error) {
	b.lock.Lock()
	provider := b.directoryProvider
	b.lock.Unlock()
	if provider == nil {
		return nil, nil
	}
	grants, err := provider(ctx)
	if err != nil {
		return nil, err
	}
	for _, grant := range grants {
		if grant.ID != id {
			continue
		}
		grant.Directory = grants
		var response coordinateResponse
		err := b.coordinator.transaction(ctx, func(tx *gorm.DB, now int64) error { return b.coordinator.network(tx, now, grant, &response) })
		return response.Network, err
	}
	return nil, errForbidden
}

func (n *peerNetwork) self() Principal {
	n.lock.RLock()
	defer n.lock.RUnlock()
	return n.directory.view.Self.clone()
}

func (p Principal) clone() Principal {
	p.Directory = nil
	p.Pipelines = slices.Clone(p.Pipelines)
	p.SelectPipelines = slices.Clone(p.SelectPipelines)
	p.LoadPipelines = slices.Clone(p.LoadPipelines)
	p.LeasePipelines = slices.Clone(p.LeasePipelines)
	p.PeerRoutes = slices.Clone(p.PeerRoutes)
	p.Relays = slices.Clone(p.Relays)
	authorities := make(map[string]string, len(p.Authorities))
	maps.Copy(authorities, p.Authorities)
	p.Authorities = authorities
	return p
}

func (n *peerNetwork) peer(id string) (networkPeer, bool) {
	n.lock.RLock()
	defer n.lock.RUnlock()
	return n.directory.peer(id)
}

func (b *Bus) networkPeer(ctx context.Context, id string) (networkPeer, error) {
	if !b.principal.Manager {
		peer, ok := b.network.peer(id)
		if !ok {
			return peer, errForbidden
		}
		return peer, nil
	}
	var row peerRow
	err := b.coordinator.db.WithORM(ctx, func(tx *gorm.DB) error { return tx.First(&row, "id = ?", id).Error })
	if err != nil {
		return networkPeer{}, err
	}
	var principal Principal
	if json.Unmarshal(row.Profile, &principal) != nil || principal.ID != id || len(row.Certificate) != 64 || !validEndpoint(row.Endpoint) {
		return networkPeer{}, errInvalid
	}
	// A dedicated relay may appear in the mesh for forwarding but never
	// receives configuration, business deliveries or credentials.
	if principal.RelayOnly {
		return networkPeer{}, errForbidden
	}
	return networkPeer{Principal: principal, Endpoint: row.Endpoint, Certificate: row.Certificate}, nil
}

func (b *Bus) refreshNetwork(ctx context.Context) error {
	status := b.mesh.Status()
	stats := status.Relay
	response, err := b.managerCall(ctx, coordinateRequest{Action: "register", Links: observedLinks(status, b.config.relayOnly), RelayOnly: b.config.relayOnly, RelayActive: uint32(stats.Active), RelayCapacity: uint32(stats.Capacity), Endpoint: b.config.Advertise, Secret: b.secret})
	if err != nil {
		return err
	}
	if response.Network == nil {
		return errInvalid
	}
	return b.network.install(ctx, *response.Network)
}

func certificateID(certificate *x509.Certificate) string {
	return digest(certificate.RawSubjectPublicKeyInfo)
}

func newPeerNetwork(ctx context.Context, box *inbox, id, certificate, advertise string) (*peerNetwork, *Coordinator, error) {
	c := &Coordinator{db: box.db}
	prepare := box.db.WithORM
	if box.initialize != nil {
		prepare = box.initialize
	}
	if err := prepare(ctx, func(tx *gorm.DB) error {
		if err := c.migrate(tx); err != nil {
			return err
		}
		return tx.AutoMigrate(&networkRow{}, &discoveryRow{})
	}); err != nil {
		return nil, nil, err
	}
	if err := box.db.WithORM(ctx, func(tx *gorm.DB) error {
		// The inbox is exclusively owned by this instance. Retire only
		// its previous local session; remote peers retain their fencing state.
		return tx.Model(&peerRow{}).Where("id = ?", id).Update("expires", int64(0)).Error
	}); err != nil {
		return nil, nil, err
	}
	if err := box.startReportSpool(ctx, id); err != nil {
		return nil, nil, err
	}
	network := &peerNetwork{db: box.db, id: id, certificate: certificate}
	var row networkRow
	err := box.db.WithORM(ctx, func(tx *gorm.DB) error { return tx.First(&row, "id = ?", id).Error })
	if err == nil {
		if row.Certificate != certificate {
			return network, c, nil
		}
		var view networkView
		if json.Unmarshal(row.Body, &view) != nil || network.validate(view) != nil {
			return nil, nil, errors.New("invalid persisted P2P network")
		}
		network.directory, err = newPeerDirectory(view)
		if err != nil {
			return nil, nil, errors.New("invalid persisted P2P network")
		}
		network.ready = true
		if advertise != "" {
			peer, ok := network.peer(id)
			if !ok || peer.Endpoint != advertise {
				network.directory = peerDirectory{}
				network.ready = false
			}
		}
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil, err
	}
	return network, c, nil
}
