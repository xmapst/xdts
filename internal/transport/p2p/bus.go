package p2p

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"

	"xdts.io/mysql/internal/credential"
	"xdts.io/mysql/internal/mesh"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
)

// Bus owns one private peer session, durable inbox and gRPC server. Data is delivered
// directly to the chosen peer. Nodes persist their own coordination; Manager discovery and
// report delivery run independently of pipeline traffic.
type Bus struct {
	mesh            *mesh.Node
	meshRefresh     chan struct{}
	observations    linkReports
	config          Config
	principal       Principal
	session, secret string
	coordinator     *Coordinator
	peerCoordinator *Coordinator
	network         *peerNetwork
	inbox           *inbox
	client          *rpcClient
	sessions        *sessionManager
	businessLanes   bool // Production buses reserve lane payloads for business records.
	listener        *trackedListener
	server          *grpc.Server
	serveDone       chan struct{}
	// local is the TLS material of the peer, which its client shares: both present and verify
	// with the same certificate, and a renewal replaces it for both.
	local             *localTLS
	ctx               context.Context
	cancel            context.CancelFunc
	lock              sync.Mutex
	authorizer        Authorizer
	directoryProvider DirectoryProvider
	reportHandler     ReportHandler
	// enroller is the Manager's certificate issuer, see SetEnroller; a Node has none.
	enroller      Enroller
	registered    bool
	closed        bool
	subscriptions map[string]*peerSubscription
	registerGate  chan struct{}
	deliveries    chan struct{}
	workers       sync.WaitGroup
	closeOnce     sync.Once
	// connections accounts for the connections of the listener, within its limits.
	connections connectionTable[*trackedConn]
	// controlSignals wakes the readers of a control journal when a record is appended to it.
	controlSignals controlSignals
	// reportDropNotes says, once in a while, that reports were dropped from the spool.
	reportDropNotes reportDropNotes
}

// startManager brings the bus of a Manager up on its coordinator, and takes the Manager's lease
// before it returns. The Nodes that register are given a view of the cluster in which a Manager
// is listed only while it holds a lease, and the Manager does not serve anyone until its
// subscriptions are set up; without its row, a Node that registers first would be given a view
// without any Manager, and refuse what the Manager sends it until it registers again.
func (config Config) startManager(coordinator *Coordinator, client *rpcClient) (*Bus, error) {
	box := &inbox{db: coordinator.db}
	bus, err := newBus(config, Principal{ID: config.ID, Manager: true}, coordinator, box, client)
	if err != nil {
		_ = coordinator.Close()
		return nil, err
	}
	ctx, cancel := context.WithTimeout(bus.ctx, 10*time.Second)
	defer cancel()
	if err := bus.ensureRegistered(ctx); err != nil {
		_ = bus.Close()
		return nil, err
	}
	return bus, nil
}

// SetAuthorizer installs the Manager's owner-based identity verifier before its
// subscription becomes ready. It is not called while holding coordination SQL.
func (b *Bus) SetAuthorizer(authorizer Authorizer) {
	b.lock.Lock()
	defer b.lock.Unlock()
	b.authorizer = authorizer
}

// SetDirectoryProvider binds configuration delivery to its committed grants.
func (b *Bus) SetDirectoryProvider(provider DirectoryProvider) {
	b.lock.Lock()
	defer b.lock.Unlock()
	b.directoryProvider = provider
	b.requestMembers()
}

// SetReportHandler binds report RPC acknowledgements to committed domain state.
func (b *Bus) SetReportHandler(handler ReportHandler) {
	b.lock.Lock()
	defer b.lock.Unlock()
	b.reportHandler = handler
}

func (b *Bus) ensureRegistered(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.ctx.Done():
		return transport.ErrClosed
	default:
	}
	if !b.principal.Manager && b.network.initialized() {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.ctx.Done():
		return transport.ErrClosed
	case b.registerGate <- struct{}{}:
	}
	defer func() { <-b.registerGate }()
	b.lock.Lock()
	registered, closed := b.registered, b.closed
	b.lock.Unlock()
	if closed {
		return transport.ErrClosed
	}
	if registered {
		return nil
	}
	var err error
	if b.principal.Manager {
		_, err = b.managerCall(ctx, coordinateRequest{Action: "register", Endpoint: b.config.Advertise, Secret: b.secret})
	} else {
		err = b.refreshNetwork(ctx)
	}
	if err == nil {
		b.lock.Lock()
		b.registered = true
		b.lock.Unlock()
	}
	return err
}

// nodeRefusedLogInterval is the longest that a Node that its Manager refuses goes without saying so.
const nodeRefusedLogInterval = 5 * time.Minute

func (b *Bus) heartbeat() {
	tick := time.NewTicker(renewInterval)
	defer tick.Stop()
	lastCleanup := time.Now()
	var lastRefused time.Time
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-tick.C:
		}
		ctx, cancel := context.WithTimeout(b.ctx, 4*time.Second)
		var err error
		if b.principal.Manager {
			err = b.ensureRegistered(ctx)
			if err == nil {
				_, err = b.managerCall(ctx, coordinateRequest{Action: "heartbeat"})
			}
		} else {
			err = b.refreshNetwork(ctx)
		}
		cancel()
		if err != nil {
			b.lock.Lock()
			b.registered = false
			b.lock.Unlock()
			// Keep retrying while limiting warnings for a rejected identity.
			if !b.principal.Manager && errors.Is(err, errForbidden) && time.Since(lastRefused) >= nodeRefusedLogInterval {
				lastRefused = time.Now()
				slog.Error("p2p manager does not accept this node; generate a new deployment package for it and enroll it again", slog.String("node_id", b.config.ID))
			}
		}
		if b.inbox.payloadDir != "" && time.Since(lastCleanup) >= time.Minute {
			bounded, stop := context.WithTimeout(b.ctx, 2*time.Second)
			if err := b.inbox.gcPayloadFiles(bounded, false); err != nil && b.ctx.Err() == nil {
				slog.Warn("p2p payload cleanup deferred")
			}
			stop()
			lastCleanup = time.Now()
		}
	}
}

// Publish confirms durable receipt, leaving business COMMIT to the pipeline
// protocol. Controls enter the load Node's journal; reports enter a local spool.
func (b *Bus) Publish(ctx context.Context, route string, body []byte) error {
	return b.publish(ctx, route, body, leaseToken{})
}

// PublishBudget returns the longest time a Publish of size bytes may take: the
// configured publish timeout for registration, routing and the durable receipt,
// plus the time the body needs at the minimum transfer rate. A caller that bounds
// a publication itself must allow at least this long, or it cuts off a transfer
// that the peers would still complete.
func (b *Bus) PublishBudget(size int) time.Duration {
	return transport.PublishBudget(b.config.PublishTimeout, size)
}

// Done closes when the peer listener or its owning service stops.
func (b *Bus) Done() <-chan struct{} { return b.ctx.Done() }

// Close cancels callbacks before releasing ownership and private storage.
func (b *Bus) Close() error {
	var result error
	b.closeOnce.Do(func() {
		b.lock.Lock()
		b.closed = true
		b.cancel()
		b.lock.Unlock()
		if b.mesh != nil {
			_ = b.mesh.Close()
		}
		b.stopRPC()
		b.workers.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, _ = b.managerCall(ctx, coordinateRequest{Action: "unregister"})
		cancel()
		b.client.Close()
		if b.inbox.close != nil {
			result = b.inbox.close()
		}
		if b.coordinator != nil {
			result = errors.Join(result, b.coordinator.Close())
		}
	})
	return result
}

func pause(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

var (
	_ transport.Bus         = (*Bus)(nil)
	_ transport.LeaseBus    = (*Bus)(nil)
	_ transport.TopologyBus = (*Bus)(nil)
)

// NewManager starts shared MySQL discovery and report delivery for a Manager.
func NewManager(config Config, dsn string) (*Bus, error) {
	if err := config.Validate(true); err != nil {
		return nil, err
	}
	client, err := newRPCClient(config)
	if err != nil {
		return nil, err
	}
	coordinator, err := NewCoordinator(dsn)
	if err != nil {
		client.Close()
		return nil, err
	}
	// One directory row per public key. A fresh session still fences every
	// run, including a restart while its previous lease has not yet expired.
	config.ID = "manager-" + certificateID(client.local.leaf())
	return config.startManager(coordinator, client)
}

// NewRelay joins discovery without starting a data consumer or accepting business RPCs.
func NewRelay(config Config) (*Bus, error) {
	config.relayOnly = true
	b, err := NewNode(config)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(b.ctx, config.PublishTimeout)
	defer cancel()
	if err = b.refreshNetwork(ctx); err != nil && (errors.Is(err, errForbidden) || !b.network.initialized()) {
		_ = b.Close()
		return nil, err
	}
	return b, nil
}

// NewNode starts a peer whose unprocessed deliveries survive process restarts.
func NewNode(config Config) (*Bus, error) {
	return newNode(config, func() (*inbox, error) { return openInbox(config.StoragePath, config.StorageKeyFile) })
}

// NewSharedNode runs the active instance of a logical Node against its fenced
// transport inbox and checkpoint store.
func NewSharedNode(config Config, state *store.NodeMySQL, key *credential.Box) (*Bus, error) {
	return newNode(config, func() (*inbox, error) { return openSharedInbox(state, key) })
}

func newNode(config Config, open func() (*inbox, error)) (*Bus, error) {
	if err := config.Validate(false); err != nil {
		return nil, err
	}
	client, err := newRPCClient(config)
	if err != nil {
		return nil, err
	}
	box, err := open()
	if err != nil {
		client.Close()
		return nil, err
	}
	bus, err := newBus(config, Principal{ID: config.ID}, nil, box, client)
	if err != nil {
		_ = box.close()
	}
	return bus, err
}

func newBus(config Config, principal Principal, coordinator *Coordinator, box *inbox, client *rpcClient) (*Bus, error) {
	session, err := newSecret()
	if err != nil {
		client.Close()
		return nil, err
	}
	secret, err := newSecret()
	if err != nil {
		client.Close()
		return nil, err
	}
	var network *peerNetwork
	var peerCoordinator *Coordinator
	if !principal.Manager {
		bounded, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		network, peerCoordinator, err = newPeerNetwork(bounded, box, principal.ID, certificateID(client.local.leaf()), config.Advertise)
		cancel()
		if err != nil {
			client.Close()
			return nil, err
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &Bus{config: config, principal: principal, coordinator: coordinator, inbox: box, session: session, secret: secret, ctx: ctx, cancel: cancel, subscriptions: map[string]*peerSubscription{}, registerGate: make(chan struct{}, 1), deliveries: make(chan struct{}, 16), client: client, serveDone: make(chan struct{}), local: client.local}
	b.network, b.peerCoordinator = network, peerCoordinator
	b.businessLanes = true
	listener, err := newTrackedListener(config.Listen, &b.connections)
	if err != nil {
		cancel()
		client.Close()
		return nil, errors.New("P2P listener failed")
	}
	b.listener = listener
	if b.config.Advertise == "" {
		b.config.Advertise = "tls://" + listener.Addr().String()
	}
	b.server = b.newPeerServer()
	b.setupMesh()
	b.workers.Add(4)
	go func() {
		defer b.workers.Done()
		defer close(b.serveDone)
		if err := b.server.Serve(b.listener); err != nil && b.ctx.Err() == nil {
			slog.Error("p2p listener stopped")
			b.cancel()
		}
	}()
	go func() { defer b.workers.Done(); b.heartbeat() }()
	go func() { defer b.workers.Done(); b.watchCertificates(certificateWatchInterval) }()
	go func() { defer b.workers.Done(); b.watchTLSFiles() }()
	if !principal.Manager && config.renewable() {
		b.workers.Add(1)
		go func() { defer b.workers.Done(); b.watchRenewal() }()
	}
	return b, nil
}
