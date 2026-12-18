package manager

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/alarm"
	"xdts.io/mysql/internal/manager/auth"
	"xdts.io/mysql/internal/manager/consistency"
	"xdts.io/mysql/internal/manager/pki"
	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	"xdts.io/mysql/internal/manager/validation"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
	"xdts.io/mysql/internal/transport/p2p"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

type requestMessage struct {
	Request *runtimev1alpha1.Request
	Reply   chan *runtimev1alpha1.Response
	// Context is the context of the call that queued the request. It is nil for a request
	// that was queued without one.
	Context context.Context
}

// timedOut prevents queued client writes from taking effect after the client
// receives a deadline error. Internal requests and node reports still run.
func (m requestMessage) timedOut() bool {
	if m.Context == nil || m.Request == nil || strings.HasPrefix(m.Request.Resource, "_") || m.Request.Resource == "wire" {
		return false
	}
	return errors.Is(m.Context.Err(), context.DeadlineExceeded)
}

// Manager serializes its working mirror in Run. With atomic storage, MySQL is
// authoritative and refreshes that mirror at every request and timer event.
// HTTP and P2P submit independent values.
type Manager struct {
	nodeProvisioning      NodeProvisioning
	nodeCertificateCache  map[string]nodeCertificateIdentity // Owner-only derived identities, invalidated by encoded credential changes.
	authentication        *auth.Authenticator
	catalog               *resources.Catalog
	config                *corev1alpha1.ManagerBootstrap
	store                 store.Interface
	bus                   transport.Bus
	inbox                 chan requestMessage
	done                  chan struct{}
	ready                 chan struct{}
	ownershipFailures     chan error
	state                 statemodel.State
	publications          chan statemodel.OutboundMessage
	inFlight              map[string]bool
	scheduledPublications map[string]bool
	lastCommandProbe      map[string]time.Time
	publicationFailures   map[string]int // Owner-only: failures in a row of each outbox message, see publication_dispatch.go.
	// deferred holds the reads that the group in flight has set aside, see deferRead. Owner-only.
	deferred map[*runtimev1alpha1.Response]func(context.Context) *runtimev1alpha1.Response
	// historyReads runs the deferred reads off the owner.
	historyReads *readRunner
	// Owner-only, enabled after a successful read-only state transaction.
	readingCommitted bool
	snapshots        snapshotCache
	// certificatesCheckedAt is when the certificates that were issued last were looked at for
	// their end, see certificate_expiry.go. Owner-only.
	certificatesCheckedAt time.Time
	// alarmsEvaluatedAt is when the alarm rules were last evaluated, see alarm_engine.go. Owner-only.
	alarmsEvaluatedAt time.Time
	// consistencyPassAt is when the cycles of the consistency checks were last looked after, consistencyRevision the
	// revision of the configuration that was current then, and consistencyRetry when a check that was not ready to
	// begin a cycle is looked at again, see consistency_run.go. None of them is state: a Manager that has lost them
	// looks again. Owner-only.
	consistencyPassAt   time.Time
	consistencyRevision uint64
	consistencyRetry    map[string]time.Time
	// recoveries is what the alarm rules that restart their pipeline by themselves have counted, see
	// alarm_recovery.go. Owner-only.
	recoveries alarm.Recoveries
	// notifications hands the alarm notifications that are due to the workers that deliver them, and
	// notificationsInFlight holds the ones they have, see alarm_dispatch.go. The second is owner-only.
	notifications         chan statemodel.AlarmNotification
	notificationsInFlight map[string]bool
	alarmSender           *alarm.Sender
}

// Ready returns a channel closed after the manager's message subscription starts.
func (m *Manager) Ready() <-chan struct{} { return m.ready }

// AsyncCall submits an independent request to the owner and waits for its response.
func (m *Manager) AsyncCall(ctx context.Context, req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, error) {
	req = iproto.CloneMessage(req)
	req.Body = append([]byte(nil), req.Body...)
	message := requestMessage{Request: req, Reply: make(chan *runtimev1alpha1.Response, 1), Context: ctx}
	select {
	case m.inbox <- message:
	case <-ctx.Done():
		return &runtimev1alpha1.Response{}, ctx.Err()
	case <-m.done:
		return &runtimev1alpha1.Response{}, errors.New("manager is stopped")
	}
	select {
	case r := <-message.Reply:
		return r, nil
	case <-ctx.Done():
		return &runtimev1alpha1.Response{}, ctx.Err()
	case <-m.done:
		return &runtimev1alpha1.Response{}, errors.New("manager is stopped")
	}
}

// Run processes requests and maintenance until ctx is canceled.
func (m *Manager) Run(ctx context.Context) error {
	defer close(m.done)
	defer m.historyReads.close()
	if err := m.checkOwnership(ctx); err != nil {
		return err
	}
	publishCtx, cancelPublisher := context.WithCancel(ctx)
	publisherDone := make(chan struct{})
	go func() {
		defer close(publisherDone)
		m.runPublicationWorker(publishCtx)
	}()
	defer func() {
		cancelPublisher()
		<-publisherDone
	}()
	notifyCtx, cancelNotifiers := context.WithCancel(ctx)
	var notifiers sync.WaitGroup
	for range alarmWorkers {
		notifiers.Go(func() { m.runNotificationWorker(notifyCtx) })
	}
	defer func() {
		cancelNotifiers()
		notifiers.Wait()
	}()
	pruneCtx, cancelPruner := context.WithCancel(ctx)
	prunerDone := make(chan struct{})
	go func() {
		defer close(prunerDone)
		m.runHistoryPruner(pruneCtx)
	}()
	defer func() {
		cancelPruner()
		<-prunerDone
	}()
	if err := m.subscribeManager(ctx, func(ctx context.Context, body []byte) error {
		bounded, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		resp, err := m.AsyncCall(bounded, &runtimev1alpha1.Request{Resource: "wire", Body: body})
		if err != nil {
			return err
		}
		if retryWireResponse(resp) {
			return errors.New(resp.Error)
		}
		return nil
	}); err != nil {
		return err
	}
	close(m.ready)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var transportDone <-chan struct{}
	if bus, ok := m.bus.(transport.LifecycleBus); ok {
		transportDone = bus.Done()
	}
	for {
		// select picks at random among the ready cases. With requests queued, a
		// cancellation would lose that draw again and again, and every lost draw
		// is a whole state transaction (up to 10 s) before the instance can stop.
		if ctx.Err() != nil {
			return nil
		}
		select {
		case <-transportDone:
			return transport.ErrClosed
		case <-ctx.Done():
			return nil
		case err := <-m.ownershipFailures:
			return err
		case incoming := <-m.inbox:
			m.handleIncoming(incoming)
		case now := <-tick.C:
			m.handleTick(ctx, now)
		}
	}
}

func (m *Manager) handleTick(ctx context.Context, now time.Time) {
	if err := m.checkOwnership(ctx); err != nil {
		return
	}
	bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	// What the alarm rules count follows the state that they counted it along with: a transaction that is
	// not kept takes with it the restarts that it queued, so it takes the count of them too.
	recoveries, revision := m.recoveries.Clone(), m.consistencyRevision
	executed, err := m.withBackgroundState(bounded, func() error { return m.updateTickState(bounded, now) })
	if err != nil {
		m.recoveries, m.consistencyRevision = recoveries, revision
		slog.Error("manager telemetry transaction failed")
		return
	}
	if !executed {
		return
	}
	// Retry only values read from a successfully committed state transaction.
	m.retryPublications(now)
	m.queueNotifications(now)
	m.reportCertificateExpiry(now)
}

func (m *Manager) updateTickState(ctx context.Context, now time.Time) error {
	// withBackgroundState already restores the mirror on transaction failure.
	_, leased := m.store.(backgroundStateStore)
	localRollback := !leased && !m.usesAtomicState()
	var before statemodel.State
	if localRollback {
		var err error
		before, err = m.copyStateForRollback()
		if err != nil {
			return err
		}
	}
	changed := false
	for key, value := range m.state.Sessions {
		if !now.Before(value.Expires) {
			delete(m.state.Sessions, key)
			changed = true
		}
	}
	if m.updateNodeLiveness(ctx, now) {
		changed = true
	}
	if m.evaluateAlarms(now) {
		changed = true
	}
	if m.runConsistencyChecks(now) {
		changed = true
	}
	if changed {
		if err := m.store.Save("manager", m.state); err != nil {
			if localRollback {
				m.state = before
			}
			return err
		}
	}
	return nil
}

func (m *Manager) retryPublications(now time.Time) {
	// Complete the current send round before retrying its prefix. Otherwise a
	// slow publisher and a full buffer can permanently starve unsent messages.
	complete := true
	active := make(map[string]bool, len(m.state.Outbox))
	for _, pending := range m.state.Outbox {
		active[pending.ID] = true
		if m.publicationReadyAt(pending, now) && !m.scheduledPublications[pending.ID] {
			complete = false
		}
	}
	for id := range m.scheduledPublications {
		if complete || !active[id] && !m.inFlight[id] {
			delete(m.scheduledPublications, id)
		}
	}
	for id := range m.inFlight {
		m.scheduledPublications[id] = true
	}
	for id := range m.lastCommandProbe {
		if !active[id] {
			delete(m.lastCommandProbe, id)
		}
	}
	for id := range m.publicationFailures {
		if !active[id] {
			delete(m.publicationFailures, id)
		}
	}
	m.queuePublicationsAt(now)
}

func (m *Manager) queuePublications() {
	m.queuePublicationsAt(time.Now().UTC())
}

func (m *Manager) queuePublicationsAt(now time.Time) {
	if m.scheduledPublications == nil {
		m.scheduledPublications = make(map[string]bool)
	}
	for _, pending := range m.state.Outbox {
		if !m.publicationReadyAt(pending, now) {
			continue
		}
		if m.inFlight[pending.ID] || m.scheduledPublications[pending.ID] {
			continue
		}
		pending.Body = append([]byte(nil), pending.Body...)
		select {
		case m.publications <- pending:
			m.inFlight[pending.ID] = true
			m.scheduledPublications[pending.ID] = true
			if pending.Kind == runtimev1alpha1.KindCommand && !pending.AcceptedAt.IsZero() {
				if m.lastCommandProbe == nil {
					m.lastCommandProbe = make(map[string]time.Time)
				}
				m.lastCommandProbe[pending.ID] = now
			}
		default:
			return
		}
	}
}

const commandProgressProbeInterval = 30 * time.Second

func (m *Manager) publicationReadyAt(pending statemodel.OutboundMessage, now time.Time) bool {
	return m.publicationDueAt(pending, now, m.lastCommandProbe[pending.ID])
}

func (m *Manager) publicationDueAt(pending statemodel.OutboundMessage, now, probe time.Time) bool {
	if !pending.DispatchUntil.IsZero() && now.Before(pending.DispatchUntil) {
		return false
	}
	if pending.Kind == runtimev1alpha1.KindCommand && !pending.AcceptedAt.IsZero() {
		latest := pending.AcceptedAt
		if probe.After(latest) {
			latest = probe
		}
		// Progress confirms durable execution. Re-query only after silence so
		// a lost terminal report can still be recovered with the same command.
		if now.Sub(latest) < commandProgressProbeInterval {
			return false
		}
	}
	// Reset commands wait for installation of the authoritative position epoch.
	if !pending.AwaitConfig {
		return true
	}
	index := slices.IndexFunc(m.state.Snapshot.Commands, func(command *runtimev1alpha1.Command) bool { return command.Id == pending.ID })
	if index < 0 {
		return false
	}
	command := m.state.Snapshot.Commands[index]
	for _, node := range m.state.Snapshot.Nodes {
		if node.Id == pending.NodeID {
			applied, _ := m.pipelineConfigurationApplied(node, command.PipelineId, pending.Revision)
			return applied
		}
	}
	return false
}

func (m *Manager) runPublicationWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case pending := <-m.publications:
			if err := m.checkOwnership(ctx); err != nil {
				return
			}
			claimed, ready, err := m.claimPublication(ctx, pending.ID)
			if err != nil || !ready {
				// Clear only this instance's scheduling mirror. Another instance
				// may hold the durable claim or may already have received the ACK.
				bounded, cancel := context.WithTimeout(ctx, 12*time.Second)
				_, _ = m.AsyncCall(bounded, &runtimev1alpha1.Request{Resource: "_publication", Id: pending.ID})
				cancel()
				continue
			}
			pending = claimed
			bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
			err = m.bus.Publish(bounded, pending.Route, pending.Body)
			cancel()
			if err != nil {
				slog.Debug("manager message publish deferred", slog.String("node_id", pending.NodeID), slog.String("kind", pending.Kind), slog.Any("error", err))
			}
			m.completePublication(ctx, pending, err == nil)
		}
	}
}

func (m *Manager) checkOwnership(ctx context.Context) error {
	checker, ok := m.store.(store.OwnershipChecker)
	if !ok {
		return nil
	}
	bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := checker.CheckOwnership(bounded); err != nil {
		select {
		case m.ownershipFailures <- err:
		default:
		}
		return err
	}
	return nil
}

// maxRequestGroup bounds how many queued requests share one state transaction.
const maxRequestGroup = 64

// handleIncoming drains requests already queued behind first and applies them as
// one group; replies are sent only after the group is durable.
func (m *Manager) handleIncoming(first requestMessage) {
	group := []requestMessage{first}
	for len(group) < maxRequestGroup && group[len(group)-1].Request.Resource != "_node_reports" {
		select {
		case next := <-m.inbox:
			// Never pull a run of committed reads into an unrelated write
			// transaction. Preserve arrival order and the independent report ACK.
			if next.Request.Resource == "_node_reports" || requestNeedsRollback(next.Request) != requestNeedsRollback(first.Request) {
				m.replyToGroup(group)
				group = []requestMessage{next}
				break
			}
			group = append(group, next)
			continue
		default:
		}
		break
	}
	m.replyToGroup(group)
}

// replyToGroup delivers the committed results for a group of requests.
//
// A report batch already contains a bounded set of observations. Commit and
// reply to it independently so other batches cannot trim its unmirrored history
// or defer its ACK behind an entire group of database transactions.
func (m *Manager) replyToGroup(group []requestMessage) {
	group = m.refuseTimedOut(group)
	if len(group) == 0 {
		return
	}
	responses, reads := m.applyGroup(group)
	for i, response := range responses {
		if response != nil {
			group[i].Reply <- response
		}
	}
	// A deferred read is answered by whichever goroutine runs it, when it is done: the owner
	// goes on to the next group, and the database lock is long released.
	for _, read := range reads {
		message := group[read.index]
		m.historyReads.start(message.Context, read.run, message.Reply)
	}
}

// refuseTimedOut answers the requests of the group whose calls have run out of time, without
// applying them, and returns the others. The answer is the one their callers were given.
func (m *Manager) refuseTimedOut(group []requestMessage) []requestMessage {
	live := make([]requestMessage, 0, len(group))
	refused := 0
	for _, message := range group {
		if !message.timedOut() {
			live = append(live, message)
			continue
		}
		refused++
		select {
		case message.Reply <- resources.Failure(503, "request timed out before it was applied"):
		default:
		}
	}
	if refused > 0 {
		slog.Warn("manager requests timed out in the queue", slog.Int("count", refused))
	}
	return live
}

// managerConsumers limits concurrent processing of node reports.
const managerConsumers = 32

type concurrentSubscriber interface {
	SubscribeConcurrent(context.Context, string, []string, int, func(context.Context, []byte) error) error
}

// subscribeManager consumes the manager queue, concurrently when the bus can.
// Node reports are deduplicated by id and ordered by their own generation, so
// they tolerate reordering.
func (m *Manager) subscribeManager(ctx context.Context, handler func(context.Context, []byte) error) error {
	if bus, ok := m.bus.(concurrentSubscriber); ok {
		return bus.SubscribeConcurrent(ctx, "manager", []string{"manager.#"}, managerConsumers, handler)
	}
	return m.bus.Subscribe(ctx, "manager", []string{"manager.#"}, handler)
}

// validateStoredRules applies the same constraints on startup as on configuration writes.
func (m *Manager) validateStoredRules() error {
	s := m.state.Snapshot
	if err := resources.UniqueIDs(s.NotificationReceivers); err != nil {
		return err
	}
	if err := resources.UniqueIDs(s.AlarmRules); err != nil {
		return err
	}
	if err := resources.UniqueIDs(s.ConsistencyChecks); err != nil {
		return err
	}
	names := make(map[string]bool)
	for _, receiver := range s.NotificationReceivers {
		if err := alarm.ValidateReceiver(receiver); err != nil {
			return err
		}
		if names[receiver.Name] {
			return errors.New("duplicate notification receiver name")
		}
		names[receiver.Name] = true
	}
	for _, rule := range s.AlarmRules {
		if err := alarm.ValidateRule(rule, s.AlarmRules, s.Pipelines, s.NotificationReceivers); err != nil {
			return err
		}
	}
	for _, check := range s.ConsistencyChecks {
		if err := consistency.Validate(check, s.ConsistencyChecks, s.Pipelines); err != nil {
			return err
		}
	}
	return nil
}

// retryWireResponse distinguishes transient manager failures from rejected
// node reports. A rejected report is already durably handled and must be ACKed
// instead of being retried until the delivery is dropped.
func retryWireResponse(response *runtimev1alpha1.Response) bool {
	return response != nil && response.Error != "" && response.Status >= 500
}

// New creates a Manager and loads or initializes its durable state.
func New(cfg *corev1alpha1.ManagerBootstrap, storage store.Interface, bus transport.Bus, provisioning NodeProvisioning) (*Manager, error) {
	if storage == nil || bus == nil {
		return nil, errors.New("manager dependencies are required")
	}
	if provisioning.Issuer == nil {
		return nil, errors.New("node certificate issuer is required")
	}
	if _, err := pki.ValidateEndpoint(provisioning.Managers); err != nil {
		return nil, errors.New("node provisioning requires a valid Manager endpoint")
	}
	m := &Manager{authentication: auth.New(cfg.SessionTTLDuration()), catalog: resources.NewCatalog(), config: cfg, store: storage, bus: bus, inbox: make(chan requestMessage, 256), done: make(chan struct{}), ready: make(chan struct{}), publications: make(chan statemodel.OutboundMessage, 64), inFlight: make(map[string]bool), notifications: make(chan statemodel.AlarmNotification, 64), alarmSender: newAlarmSender(), historyReads: newReadRunner(historyReadConcurrency, historyReadBacklog, historyQueryTimeout)}
	m.nodeProvisioning = provisioning
	m.ownershipFailures = make(chan error, 1)
	initialize := func() error {
		found, err := storage.Load("manager", &m.state)
		if err != nil {
			return err
		}
		if found && m.state.Schema != 1 {
			return errors.New("unsupported manager storage schema")
		}
		if !found {
			hash, err := m.authentication.HashPassword(cfg.GetAdminPassword())
			if err != nil {
				return err
			}
			id := metav1.NewID()
			m.state = statemodel.State{Schema: 1, NodeSecrets: map[string]string{}, UserSecrets: map[string]string{id: hash}, PipelineSecrets: map[string]string{}, Snapshot: statemodel.NewSnapshot(), MetricTotals: map[string]*telemetryv1alpha1.Metric{}, MetricTotalsSince: time.Now().UTC()}
			m.state.Snapshot.Users = append(m.state.Snapshot.Users, &corev1alpha1.User{Id: id, Username: cfg.GetAdminUsername(), Role: "ADMIN", RealName: "管理员", Enabled: true})
			if err := validation.Snapshot(m.state.Snapshot); err != nil {
				return err
			}
			if err := storage.Save("manager", m.state); err != nil {
				return err
			}
		}
		if m.state.NodeSecrets == nil || m.state.UserSecrets == nil || m.state.PipelineSecrets == nil {
			return errors.New("manager storage credentials are incomplete")
		}
		if m.state.Sessions == nil {
			m.state.Sessions = make(map[string]statemodel.UserSession)
		}
		if m.state.NodeCertificates == nil {
			m.state.NodeCertificates = make(map[string]string)
		}
		if m.state.NodeEnrollments == nil {
			m.state.NodeEnrollments = make(map[string]string)
		}
		for key, value := range m.state.Sessions {
			if err := value.Validate(key); err != nil {
				return err
			}
		}
		if err := m.validateReportProgress(); err != nil {
			return err
		}
		if err := validation.Snapshot(m.state.Snapshot); err != nil {
			return fmt.Errorf("manager storage contains invalid configuration: %w", err)
		}
		if err := m.validateStoredRules(); err != nil {
			return fmt.Errorf("manager storage contains invalid monitoring configuration: %w", err)
		}
		pruned := m.pruneNodeEnrollments(time.Now().UTC())
		if err := m.validateStoredNodeCredentials(); err != nil {
			return err
		}
		for _, archive := range m.state.Configurations {
			if err := archive.Config.Pipeline.ValidateNodes(); err != nil {
				return fmt.Errorf("manager storage contains invalid configuration history revision %d: %w", archive.Revision, err)
			}
			if err := engine.Validate(archive.Config); err != nil {
				return fmt.Errorf("manager storage contains invalid configuration history revision %d: %w", archive.Revision, err)
			}
		}
		if pruned > 0 {
			if err := storage.Save("manager", m.state); err != nil {
				return err
			}
		}
		for i := range m.state.Outbox {
			pending := &m.state.Outbox[i]
			if pending.DispatchToken != "" && !statemodel.ValidUUID(pending.DispatchToken) || !pending.DispatchUntil.IsZero() && (pending.DispatchUntil.Year() < 1000 || pending.DispatchUntil.Year() > 9999) || pending.DispatchToken != "" && pending.DispatchUntil.IsZero() {
				return errors.New("manager storage contains invalid publication claim")
			}
			e, err := runtimev1alpha1.DecodeEnvelope(pending.Body)
			if err != nil || !e.Verify(m.state.NodeSecrets[pending.NodeID]) || e.NodeId != pending.NodeID || e.Kind != pending.Kind || e.Revision != pending.Revision || pending.Route != iproto.NodeRoute(pending.NodeID, pending.Kind) || (pending.Kind != runtimev1alpha1.KindConfig && pending.Kind != runtimev1alpha1.KindCommand) {
				return errors.New("manager storage contains invalid outbound message")
			}
			if pending.Kind == runtimev1alpha1.KindConfig {
				var runtime = &runtimev1alpha1.RuntimeConfig{}
				if e.Id != pending.ID || e.DecodePayload(runtime) != nil || runtime.NodeId != pending.NodeID || runtime.Revision != pending.Revision {
					return errors.New("manager storage contains invalid config identity")
				}
				if err := validateRuntimeConfiguration(runtime); err != nil {
					return fmt.Errorf("manager storage contains invalid outbound configuration: %w", err)
				}
			}
			if pending.Kind == runtimev1alpha1.KindCommand {
				var cmd = &runtimev1alpha1.Command{}
				if e.DecodePayload(cmd) != nil || cmd.Id != pending.ID {
					return errors.New("manager storage contains invalid command identity")
				}
				pending.AwaitConfig = cmd.Action == "reset-position" || cmd.Action == "delete-position"
				if !pending.AcceptedAt.IsZero() && !isFullSyncAction(cmd.Action) {
					return errors.New("manager storage contains invalid command acceptance")
				}
			} else if !pending.AcceptedAt.IsZero() {
				return errors.New("manager storage contains invalid outbound acceptance")
			}
		}
		return m.validateMetricTotals()
	}
	bounded, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := m.withState(bounded, initialize); err != nil {
		return nil, err
	}
	if peer, ok := bus.(interface{ SetAuthorizer(p2p.Authorizer) }); ok {
		peer.SetAuthorizer(m.authorizePeer)
	}
	if peer, ok := bus.(interface{ SetDirectoryProvider(p2p.DirectoryProvider) }); ok {
		peer.SetDirectoryProvider(m.peerDirectory)
	}
	if peer, ok := bus.(interface{ SetReportHandler(p2p.ReportHandler) }); ok {
		peer.SetReportHandler(m.receiveNodeReports)
	}
	if peer, ok := bus.(interface{ SetEnroller(p2p.Enroller) }); ok {
		peer.SetEnroller(enrollerOf{m: m})
	}
	return m, nil
}

func validateRuntimeConfiguration(cfg *runtimev1alpha1.RuntimeConfig) error {
	if err := cfg.ValidateAssignments(); err != nil {
		return err
	}
	for _, pc := range cfg.Pipelines {
		if err := engine.Validate(pc); err != nil {
			return err
		}
	}
	for _, archive := range cfg.History {
		if err := engine.Validate(archive.Config); err != nil {
			return err
		}
	}
	return nil
}
