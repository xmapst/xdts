package manager

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/resources"
	"xdts.io/mysql/internal/transport/p2p"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

func (m *Manager) authorizePeer(ctx context.Context, authentication p2p.Authentication) (p2p.Principal, error) {
	select {
	case <-m.ready:
	default:
		return p2p.Principal{}, errors.New("manager is not ready")
	}
	body, err := json.Marshal(authentication)
	if err != nil {
		return p2p.Principal{}, err
	}
	response, err := m.AsyncCall(ctx, &runtimev1alpha1.Request{Resource: "_p2p_auth", Method: http.MethodGet, Body: body})
	if err != nil {
		return p2p.Principal{}, err
	}
	if response.Status == http.StatusUnauthorized {
		return p2p.Principal{}, p2p.ErrUnauthorized
	}
	if response.Status != http.StatusOK {
		return p2p.Principal{}, errors.New("peer authorization unavailable")
	}
	var principal p2p.Principal
	if err := json.Unmarshal(response.Body, &principal); err != nil {
		return principal, errors.New("invalid peer authorization response")
	}
	return principal, nil
}

func (m *Manager) peerDirectory(ctx context.Context) ([]p2p.Principal, error) {
	response, err := m.AsyncCall(ctx, &runtimev1alpha1.Request{Resource: "_p2p_directory", Method: http.MethodGet})
	if err != nil {
		return nil, err
	}
	var directory []p2p.Principal
	if response.Status != http.StatusOK || json.Unmarshal(response.Body, &directory) != nil {
		return nil, errors.New("peer directory unavailable")
	}
	return directory, nil
}

func (m *Manager) handlePeerDirectory() *runtimev1alpha1.Response {
	directory := make([]p2p.Principal, 0, len(m.state.Snapshot.Nodes))
	for _, node := range m.state.Snapshot.Nodes {
		directory = append(directory, m.peerPrincipal(node.Id))
	}
	return resources.Success(http.StatusOK, directory)
}

// handlePeerAuthentication runs only in the Manager owner and reads the same
// committed identity and assignment authority used by configuration delivery.
func (m *Manager) handlePeerAuthentication(body []byte) *runtimev1alpha1.Response {
	var authentication p2p.Authentication
	if json.Unmarshal(body, &authentication) != nil || !authentication.Verify(m.state.NodeSecrets[authentication.ID], time.Now()) {
		return resources.Failure(http.StatusUnauthorized, "invalid peer identity")
	}
	index := slices.IndexFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == authentication.ID })
	if index < 0 {
		return resources.Failure(http.StatusUnauthorized, "peer is absent")
	}
	if authentication.Certificate == "" || m.issuedCertificateFingerprint(authentication.ID) != authentication.Certificate {
		return resources.Failure(http.StatusUnauthorized, "peer certificate does not match its issued identity")
	}
	principal := m.peerPrincipal(authentication.ID)
	for _, node := range m.state.Snapshot.Nodes {
		principal.Directory = append(principal.Directory, m.peerPrincipal(node.Id))
	}
	return resources.Success(http.StatusOK, principal)
}

// peerPrincipal reads one committed Manager snapshot, including the historical
// grants needed to drain outputs. Only current selectors may acquire a lease.
func (m *Manager) peerPrincipal(id string) p2p.Principal {
	principal := p2p.Principal{ID: id, Revision: m.state.Snapshot.Revision, Authorities: map[string]string{}}
	index := slices.IndexFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == id })
	if index >= 0 {
		node := m.state.Snapshot.Nodes[index]
		principal.Endpoint = node.Advertise
		principal.RelayPolicy, principal.Relays = node.RelayPolicy, slices.Clone(node.Relays)
		// The key that the node was issued a certificate for, which is the only one that the peers
		// accept as the node's. A node that was not issued one, or whose credentials were reset, has
		// none, and is in no view.
		principal.Certificate = m.issuedCertificateFingerprint(id)
		if principal.Certificate != "" {
			principal.DeviceID = m.nodeCertificateCache[id].deviceID
		}
	}
	// Disabled nodes still receive their empty configuration, return ACKs and
	// drain authenticated historical reports; no task grants remain.
	if index < 0 || !m.state.Snapshot.Nodes[index].Enabled {
		return principal
	}
	principal.Relay = true
	requiresCompatible := make(map[string]bool)
	if !supportsTargetOrder(m.state.Snapshot.Nodes[index]) {
		for _, pipeline := range m.state.Snapshot.Pipelines {
			if !slices.Contains(pipeline.SelectNodes, id) && !slices.Contains(pipeline.LoadNodes, id) {
				continue
			}
			archive := m.configurationAt(pipeline.Id, m.state.Snapshot.Revision)
			if archive.GetConfig().GetTargetOrdered() {
				requiresCompatible[pipeline.Id] = true
			}
		}
	}
	add := func(pipeline *corev1alpha1.Pipeline) {
		if pipeline == nil || requiresCompatible[pipeline.Id] {
			return
		}
		selecting, loading := slices.Contains(pipeline.SelectNodes, id), slices.Contains(pipeline.LoadNodes, id)
		if selecting && !slices.Contains(principal.SelectPipelines, pipeline.Id) {
			principal.SelectPipelines = append(principal.SelectPipelines, pipeline.Id)
		}
		if loading && !slices.Contains(principal.LoadPipelines, pipeline.Id) {
			principal.LoadPipelines = append(principal.LoadPipelines, pipeline.Id)
		}
		if loading {
			for _, sourceNode := range pipeline.SelectNodes {
				for _, kind := range []string{"claim-result", "prepared", "data-ack"} {
					route := iproto.NodeRoute(sourceNode, kind)
					if !slices.Contains(principal.PeerRoutes, route) {
						principal.PeerRoutes = append(principal.PeerRoutes, route)
					}
				}
			}
		}
		if (selecting || loading) && !slices.Contains(principal.Pipelines, pipeline.Id) {
			principal.Pipelines = append(principal.Pipelines, pipeline.Id)
		}
		if (selecting || loading) && len(pipeline.LoadNodes) == 1 {
			if _, exists := principal.Authorities[pipeline.Id]; !exists {
				principal.Authorities[pipeline.Id] = pipeline.LoadNodes[0]
			}
		}
	}
	for _, pipeline := range m.state.Snapshot.Pipelines {
		add(pipeline)
	}
	principal.LeasePipelines = slices.Clone(principal.SelectPipelines)
	// In-flight batches retain their immutable historical assignment until the
	// configuration transition drains them; transport must allow their COMMIT.
	for _, archive := range m.state.Configurations {
		add(archive.GetConfig().GetPipeline())
	}
	return principal
}
