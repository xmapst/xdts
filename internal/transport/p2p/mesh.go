package p2p

import (
	"context"
	"log/slog"
	"net"
	"time"

	"xdts.io/mysql/internal/mesh"
)

// publishMembers updates transport identities while keeping pipeline grants in the business directory.
func (b *Bus) publishMembers(d peerDirectory) {
	policy, relays := b.config.RelayPolicy, b.config.Relays
	if policy == "" {
		policy, relays = d.view.Self.RelayPolicy, d.view.Self.Relays
	}
	if b.principal.Manager || b.config.relayOnly {
		policy, relays = "", nil
	}
	if err := b.mesh.UpdateWithRelayPolicy(d.view.Version, d.view.Members, policy, relays); err != nil && b.ctx.Err() == nil {
		slog.Error("mesh directory rejected", slog.Uint64("version", d.view.Version), slog.String("error_code", "DISCOVERY_INVALID"))
	}
}

func (b *Bus) setupMesh() {
	config := mesh.Config{ID: b.principal.ID, Relay: true, TLS: b.local.config}
	if !b.principal.Manager && !b.config.relayOnly {
		config.RelayPolicy, config.Relays = b.config.RelayPolicy, b.config.Relays
	}
	b.mesh = mesh.New(config)
	b.client.mesh = b.mesh
	if b.network != nil {
		b.network.publish = b.publishMembers
		if b.network.ready {
			b.publishMembers(b.network.directory)
		}
	}
	if b.principal.Manager {
		b.meshRefresh = make(chan struct{}, 1)
		b.workers.Go(b.refreshMembers)
	}
	b.workers.Go(b.discover)
	b.workers.Go(func() {
		if err := b.server.Serve(&trackedListener{Listener: b.mesh, connections: &b.connections}); err != nil && b.ctx.Err() == nil {
			b.cancel()
		}
	})
}

func (b *Bus) requestMembers() {
	select {
	case b.meshRefresh <- struct{}{}:
	default:
	}
}

// refreshMembers refreshes the mesh directory outside the Manager state loop.
func (b *Bus) refreshMembers() {
	tick := time.NewTicker(renewInterval)
	defer tick.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-b.meshRefresh:
			if !pause(b.ctx, 100*time.Millisecond) {
				return
			}
			select {
			case <-b.meshRefresh:
			default:
			}
		case <-tick.C:
		}
		ctx, cancel := context.WithTimeout(b.ctx, 3*time.Second)
		d, ready, err := b.diagnosticDirectory(ctx)
		cancel()
		if err == nil && ready {
			b.publishMembers(d)
		}
	}
}

// MeshStatus returns the local mesh routing and stream counters.
func (b *Bus) MeshStatus() mesh.Status {
	status := b.mesh.Status()
	if b.principal.Manager {
		status.Reports = b.observations.snapshot(status, time.Now())
	}
	return status
}

// dialer selects a mesh connection for pinned peers and a configured address for bootstrap calls.
func (c *rpcClient) dialer(pin string) func(context.Context, string) (net.Conn, error) {
	if pin == "" || c.mesh == nil {
		return dialEndpoint
	}
	return func(ctx context.Context, address string) (net.Conn, error) {
		id, ok := c.mesh.Resolve(address, pin)
		if !ok {
			return nil, mesh.ErrPeer
		}
		return c.mesh.DialPeer(ctx, id)
	}
}
