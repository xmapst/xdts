package manager

import (
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"

	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/auth"
	"xdts.io/mysql/internal/manager/pki"
	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	"xdts.io/mysql/internal/manager/validation"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

func (m *Manager) handleReadRequest(req *runtimev1alpha1.Request) *runtimev1alpha1.Response {
	if req.Resource == "metric-totals" {
		if req.Id != "" {
			return resources.Failure(404, "resource not found")
		}
		return m.handleMetricTotalsRequest()
	}
	source := m.state.Snapshot
	if req.Resource == "statuses" {
		source = &runtimev1alpha1.Snapshot{Statuses: m.pipelineStatusView()}
	}
	s := publicCollection(source, req.Resource, req.Id)
	value, ok := resources.ReadSnapshot(s, req.Resource, req.Id)
	if !ok {
		return resources.Failure(404, "resource not found")
	}
	return resources.Success(200, value)
}

func (m *Manager) handleWriteRequest(req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, bool) {
	return m.applyWrite(req, false)
}

// applyWrite carries out a write with one decision handleWriteRequest leaves
// out: whether a node deletion is the forced kind, which does not wait for the
// node to acknowledge the empty configuration (see checkNodeDeletable). The flag
// changes nothing else.
func (m *Manager) applyWrite(req *runtimev1alpha1.Request, forceNodeDeletion bool) (*runtimev1alpha1.Response, bool) {
	if req.Resource == "nodes/commands" {
		return m.handleCommandRequest(req)
	}
	old, err := m.copyStateForRollback()
	if err != nil {
		return resources.Failure(500, "state copy failed"), false
	}
	rollback := func(err error) (*runtimev1alpha1.Response, bool) {
		m.state = old
		status := 400
		if errors.Is(err, errFullSyncConflict) || errors.Is(err, errNodeStillOnline) || errors.Is(err, errTargetOrderDrain) {
			status = 409
		}
		if err.Error() == "resource not found" {
			status = 404
		}
		return resources.Failure(status, err.Error()), false
	}
	s := m.state.Snapshot
	if req.Method == "DELETE" && (req.Resource == "pipelines" || req.Resource == "channels") {
		for _, pipeline := range old.Snapshot.Pipelines {
			if req.Resource == "pipelines" && pipeline.Id == req.Id || req.Resource == "channels" && pipeline.ChannelId == req.Id {
				if err := m.ensurePipelineStopped(pipeline); err != nil {
					return rollback(err)
				}
			}
		}
	}
	var result any
	var targetOrderChanges map[string]bool
	configChanged := true
	createdID := ""
	if req.Method == http.MethodPost {
		createdID = metav1.NewID()
	}
	switch req.Resource {
	case "scripts":
		var value = &corev1alpha1.Script{}
		s.Scripts, value, err = resources.EditList(s.Scripts, req, createdID)
		configChanged = false
		if err == nil && req.Method == http.MethodPut {
			configChanged, err = m.checkScriptUpdate(old.Snapshot, value)
		}
		result = iproto.CloneMessage(value)
	case "nodes":
		if req.Method == "DELETE" {
			if slices.ContainsFunc(s.Sources, func(source *corev1alpha1.DataSource) bool { return source.NodeId == req.Id }) {
				return rollback(errors.New("node remains referenced by a data source"))
			}
			if slices.ContainsFunc(s.Nodes, func(node *corev1alpha1.Node) bool { return slices.Contains(node.Relays, req.Id) }) {
				return rollback(errors.New("node remains referenced as a relay"))
			}
			for _, node := range old.Snapshot.Nodes {
				if node.Id == req.Id {
					if err := m.checkNodeDeletable(node, forceNodeDeletion); err != nil {
						return rollback(err)
					}
				}
			}
		}
		var value = &corev1alpha1.Node{}
		var nodes []*corev1alpha1.Node
		nodes, value, err = resources.EditList(s.Nodes, req, createdID)
		if err == nil && req.Method != http.MethodDelete {
			var previous *corev1alpha1.Node
			for _, node := range old.Snapshot.Nodes {
				if node.Id == value.Id {
					previous = node
					break
				}
			}
			if err := m.prepareNodeCredentials(value, previous); err != nil {
				return rollback(err)
			}
		}
		if err == nil && req.Method == http.MethodPut && !value.Enabled && slices.ContainsFunc(old.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == value.Id && node.Enabled }) {
			// Revoking task grants before a STOP/PAUSE transition drains would
			// strand its pending batches and prevent the empty config's ACK.
			for _, pipeline := range old.Snapshot.Pipelines {
				if validation.NodeOwnsPipelineStage(pipeline, value.Id, "PIPELINE") {
					if err := m.ensurePipelineStopped(pipeline); err != nil {
						return rollback(err)
					}
				}
			}
		}
		// Drain checks use the acknowledged node status. A decoded edit has no
		// runtime revision until those fields are restored below.
		s.Nodes = nodes
		result = iproto.CloneMessage(value)
		if err == nil && req.Method != "DELETE" {
			if m.state.NodeSecrets[value.Id] == "" {
				return rollback(errors.New("node token is required"))
			}
			for i := range s.Nodes {
				if s.Nodes[i].Id == value.Id {
					s.Nodes[i].System = nil
					s.Nodes[i].Status = "OFFLINE"
					s.Nodes[i].LastSeen = nil
					s.Nodes[i].ConfigRevision = 0
					for _, n := range old.Snapshot.Nodes {
						if n.Id == value.Id {
							if n.System != nil {
								systemInfo := iproto.CloneMessage(n.System)
								s.Nodes[i].System = systemInfo
							}
							s.Nodes[i].Status = n.Status
							s.Nodes[i].LastSeen = n.LastSeen
							s.Nodes[i].ConfigRevision = n.ConfigRevision
						}
					}
					result = iproto.CloneMessage(s.Nodes[i])
				}
			}
		}
	case "sources":
		var value = &corev1alpha1.DataSource{}
		s.Sources, value, err = resources.EditList(s.Sources, req, createdID)
		if err == nil && req.Method != "DELETE" {
			if value.NodeId == "" {
				return rollback(errors.New("source node is required"))
			}
			receiptSchema := value.Properties[database.AtomicReceiptSchemaProperty]
			receiptGC, hasReceiptGC := value.Properties[database.AtomicReceiptGCProperty]
			commandReceiptGC, hasCommandReceiptGC := value.Properties[database.AtomicCommandReceiptGCProperty]
			var previousReceiptSchema string
			var previousReceiptGC string
			var previousCommandReceiptGC string
			if req.Method == "PUT" {
				for _, before := range old.Snapshot.Sources {
					if before.Id != value.Id {
						continue
					}
					if before.NodeId != "" && before.NodeId != value.NodeId {
						return rollback(errors.New("source node ownership is immutable; create a new source"))
					}
					if sourceIdentityChanged(before, value) && m.sourceIdentityInitialized(value.Id) {
						return rollback(errors.New("initialized pipeline source server identity cannot change; create a new source and pipeline and run full synchronization"))
					}
					previousReceiptSchema = before.Properties[database.AtomicReceiptSchemaProperty]
					previousReceiptGC = before.Properties[database.AtomicReceiptGCProperty]
					previousCommandReceiptGC = before.Properties[database.AtomicCommandReceiptGCProperty]
					if previousReceiptSchema != "" && previousReceiptSchema != receiptSchema && m.sourceIdentityInitialized(value.Id) {
						return rollback(errors.New("cannot change the atomic receipt schema of an initialized pipeline endpoint"))
					}
					break
				}
			}
			if receiptSchema != "" && receiptSchema != previousReceiptSchema || hasReceiptGC && receiptGC != previousReceiptGC || hasCommandReceiptGC && commandReceiptGC != previousCommandReceiptGC {
				if err := m.ensureAtomicReceiptNodes(hasReceiptGC || hasCommandReceiptGC, hasCommandReceiptGC, value.NodeId); err != nil {
					return rollback(err)
				}
				for _, pipeline := range s.Pipelines {
					if pipeline.SourceId == value.Id || pipeline.TargetId == value.Id {
						if err := m.ensureAtomicReceiptNodes(hasReceiptGC || hasCommandReceiptGC, hasCommandReceiptGC, pipelineNodes(pipeline)...); err != nil {
							return rollback(err)
						}
					}
				}
			}
			for i := range s.Sources {
				if s.Sources[i].Id == value.Id {
					if value.Password == "" {
						for _, v := range old.Snapshot.Sources {
							if v.Id == value.Id {
								s.Sources[i].Password = v.Password
							}
						}
					}
					if s.Sources[i].Charset == "" {
						s.Sources[i].Charset = "utf8mb4"
					}
					value = iproto.CloneMessage(s.Sources[i])
				}
			}
			if req.Method == "PUT" {
				for _, before := range old.Snapshot.Sources {
					if before.Id == value.Id && sourceConnectionChanged(before, value) {
						if err := m.ensureResourceEditStopped(value.Id); err != nil {
							return rollback(err)
						}
					}
				}
			}
		}
		result = value.Public()
	case "channels":
		var value = &corev1alpha1.Channel{}
		s.Channels, value, err = resources.EditList(s.Channels, req, createdID)
		if err == nil && req.Method != http.MethodDelete {
			// A form may have been opened before a state transition. Only the
			// state action may change an existing channel's running state.
			if req.Method == http.MethodPut {
				for _, before := range old.Snapshot.Channels {
					if before.Id == value.Id {
						value.Status = before.Status
						break
					}
				}
			} else if value.Status == "" {
				value.Status = "STOP"
			}
			if value.SyncMode == "" {
				value.SyncMode = "FIELD"
			}
			if value.SyncConsistency == "" {
				value.SyncConsistency = "BASE"
			}
			if value.RemedyDelaySeconds == 0 {
				value.RemedyDelaySeconds = 60
			}
		}
		result = value
	case "channels/state":
		if req.Method != "POST" {
			return rollback(errors.New("method not allowed"))
		}
		var input apiv1alpha1.ChannelStateRequest
		err = resources.DecodeStrict(req.Body, &input)
		found := false
		for _, channel := range s.Channels {
			if channel.Id == req.Id {
				if err == nil && channel.Status == "STOP" && input.Status == "PAUSE" {
					return resources.Failure(http.StatusConflict, "stopped channel cannot be paused"), false
				}
				if err == nil && input.Status == "START" && channel.Status != "START" {
					targetOrderChanges, err = m.targetOrderOnStart(channel.Id)
					if err != nil {
						return rollback(err)
					}
				}
				channel.Status = input.Status
				result = iproto.CloneMessage(channel)
				found = true
			}
		}
		if !found {
			err = errors.New("resource not found")
		}
	case "pipelines":
		var value = &corev1alpha1.Pipeline{}
		s.Pipelines, value, err = resources.EditList(s.Pipelines, req, createdID)
		if err == nil && req.Method == http.MethodPost {
			for _, archive := range old.Configurations {
				if archive.GetConfig().GetPipeline().GetId() == value.Id {
					return rollback(errors.New("pipeline id was previously used; create a new identity"))
				}
			}
		}
		if err == nil && req.Method != "DELETE" {
			var previous *corev1alpha1.Pipeline
			for i := range old.Snapshot.Pipelines {
				if old.Snapshot.Pipelines[i].Id == value.Id {
					previous = old.Snapshot.Pipelines[i]
					break
				}
			}
			if previous != nil && !slices.Equal(previous.MappingIds, value.MappingIds) {
				if err := m.ensurePipelineStopped(previous); err != nil {
					return rollback(err)
				}
			}
			if previous != nil && previous.ChannelId != value.ChannelId {
				return rollback(errors.New("pipeline channel ownership is immutable; create a new pipeline"))
			}
			if value.Parameters == nil {
				value.Parameters = &corev1alpha1.PipelineParameters{}
			}
			if value.Parameters.StartPosition == nil {
				value.Parameters.StartPosition = &corev1alpha1.Position{}
			}
			if err := m.bindPipelineSources(value, previous); err != nil {
				return rollback(err)
			}
			if err := validation.NormalizePipelineNodes(value); err != nil {
				return rollback(err)
			}
			if previous != nil && !slices.Equal(previous.SelectNodes, value.SelectNodes) {
				// Moving the Select assignment already requires the old route to be drained.
				targetOrderChanges = map[string]bool{value.Id: false}
			}
			if err := m.validatePipelineCheckpoint(value, previous); err != nil {
				return rollback(err)
			}
			for i := range s.Pipelines {
				if s.Pipelines[i].Id == value.Id {
					s.Pipelines[i] = iproto.CloneMessage(value)
				}
			}
			if req.Method == "POST" && value.Parameters.PositionEpoch != 0 {
				return rollback(errors.New("new pipeline position epoch must be zero"))
			}
			if req.Method == "PUT" {
				for _, before := range old.Snapshot.Pipelines {
					previousParallelism, nextParallelism := before.Parameters.Parallelism, value.Parameters.Parallelism
					if previousParallelism == 0 {
						previousParallelism = 1
					}
					if nextParallelism == 0 {
						nextParallelism = 1
					}
					if before.Id == value.Id && (!sameNodeSet(before.SelectNodes, value.SelectNodes) || previousParallelism != nextParallelism) {
						if !m.canReduceParallelismForRecovery(before, value) {
							if err := m.ensurePipelineStopped(before); err != nil {
								return rollback(err)
							}
						}
					}
					if before.Id == value.Id && (before.Parameters.SelectorMode != value.Parameters.SelectorMode) {
						return rollback(errors.New("pipeline source binding cannot change in place; create a new stopped pipeline"))
					}
					if before.Id == value.Id && before.Parameters.PositionEpoch != value.Parameters.PositionEpoch {
						return rollback(errors.New("position epoch is owned by position reset commands"))
					}
					if before.Id == value.Id && !before.Parameters.StartPosition.Equal(value.Parameters.StartPosition) {
						return rollback(errors.New("use position reset command to change the start position"))
					}
				}
			}
			for i := range s.Pipelines {
				if s.Pipelines[i].Id == value.Id {
					p := s.Pipelines[i].Parameters
					if p.SelectorMode == "" {
						p.SelectorMode = "BINLOG"
					}
					if p.BatchSize == 0 {
						p.BatchSize = 1000
					}
					if p.LoadBatchSize == 0 {
						p.LoadBatchSize = 50
					}
					if p.Parallelism == 0 {
						p.Parallelism = 1
					}
					if p.PollIntervalMs == 0 {
						p.PollIntervalMs = 1000
					}
					if p.RetryLimit == 0 {
						p.RetryLimit = 3
					}
					if p.ConflictPolicy == "" {
						p.ConflictPolicy = "UPSERT"
					}
					value = iproto.CloneMessage(s.Pipelines[i])
				}
			}
			if err := m.ensurePipelineSecret(value.Id); err != nil {
				return rollback(err)
			}
		}
		result = iproto.CloneMessage(value)
	case "mappings":
		var value *corev1alpha1.Mapping
		value, configChanged, err = m.editMapping(req, createdID, old.Snapshot)
		result = value
	case "roles":
		configChanged = false
		if req.Method == http.MethodDelete && slices.ContainsFunc(s.Users, func(u *corev1alpha1.User) bool { return u.Role == req.Id }) {
			return rollback(errors.New("role is assigned to users"))
		}
		var role *corev1alpha1.AccessRole
		s.Roles, role, err = resources.EditList(s.Roles, req, createdID)
		if role != nil {
			result = role.DeepCopy()
		}
	case "users":
		var value = &corev1alpha1.User{}
		s.Users, value, err = resources.EditList(s.Users, req, createdID)
		configChanged = false
		if err == nil && req.Method != "DELETE" {
			if value.Password != "" {
				var hash string
				hash, err = m.authentication.HashPassword(value.Password)
				if err == nil {
					m.state.UserSecrets[value.Id] = hash
				}
			}
			if m.state.UserSecrets[value.Id] == "" {
				return rollback(errors.New("user password is required"))
			}
			for i := range s.Users {
				if s.Users[i].Id == value.Id {
					s.Users[i].Password = ""
					value = iproto.CloneMessage(s.Users[i])
				}
			}
			result = iproto.CloneMessage(value)
		}
	case "alarm-rules":
		var value = &corev1alpha1.AlarmRule{}
		s.AlarmRules, value, err = resources.EditList(s.AlarmRules, req, createdID)
		configChanged = false
		if err == nil && req.Method != http.MethodDelete {
			if err := checkAlarmRule(s, value); err != nil {
				return rollback(err)
			}
		}
		result = iproto.CloneMessage(value)
	case "consistency-checks":
		var value = &corev1alpha1.ConsistencyCheck{}
		s.ConsistencyChecks, value, err = resources.EditList(s.ConsistencyChecks, req, createdID)
		configChanged = false
		if err == nil && req.Method != http.MethodDelete {
			if err := checkConsistencyCheck(old.Snapshot, s, value); err != nil {
				return rollback(err)
			}
			// What the check knew was found under the check as it was.
			m.applyConsistencyEdit(old.Snapshot, value, time.Now().UTC())
		}
		if err == nil && req.Method == http.MethodDelete {
			// What the check found goes with it, and so does the cycle that was running.
			m.dropConsistencyWork(s, func(checkID, _ string) bool { return checkID == req.Id })
		}
		result = iproto.CloneMessage(value)
	case "notification-receivers":
		var value = &corev1alpha1.NotificationReceiver{}
		s.NotificationReceivers, value, err = resources.EditList(s.NotificationReceivers, req, createdID)
		configChanged = false
		if err == nil {
			if err := checkNotificationReceiver(old.Snapshot, s, value, req.Id); err != nil {
				return rollback(err)
			}
		}
		// What is answered of a receiver is what any reader is told of it, with no address or secret.
		result = value.Public()
	default:
		return resources.Failure(404, "resource not found"), false
	}
	if err != nil {
		return rollback(err)
	}
	if err := validation.Snapshot(s); err != nil {
		return rollback(err)
	}
	if req.Resource == "users" && req.Method == "DELETE" {
		delete(m.state.UserSecrets, req.Id)
	}
	if req.Resource == "users" {
		m.endSessionsAfterUserWrite(req, old)
	}
	if req.Resource == "nodes" && req.Method == "DELETE" {
		delete(m.state.NodeSecrets, req.Id)
		m.retireNodeCertificate(req.Id)
		m.retireNodeWork(req.Id, time.Now().UTC())
	}
	if req.Resource == "pipelines" && req.Method == "DELETE" {
		delete(m.state.PipelineSecrets, req.Id)
		// The rules of a pipeline go with it. What they said stays in the events.
		s.AlarmRules = slices.DeleteFunc(s.AlarmRules, func(rule *corev1alpha1.AlarmRule) bool { return rule.PipelineId == req.Id })
		// So are its consistency checks, with what they found.
		s.ConsistencyChecks = slices.DeleteFunc(s.ConsistencyChecks, func(check *corev1alpha1.ConsistencyCheck) bool { return check.PipelineId == req.Id })
		m.dropConsistencyWork(s, func(_, pipelineID string) bool { return pipelineID == req.Id })
	}
	s.Revision++
	if configChanged {
		if err := m.archiveTargetOrderChanges(targetOrderChanges); err != nil {
			return rollback(err)
		}
		m.prunePipelineConfigurationObservations()
		if err := m.queueNodeConfigurations(); err != nil {
			return rollback(err)
		}
	}
	auditAction := req.Method
	if req.Resource == "roles" && req.Method == http.MethodPut {
		for _, u := range s.Users {
			if u.Role == req.Id {
				m.endUserSessions(u.Id, "")
			}
		}
	}
	if req.Resource == "users" && req.Method == http.MethodPut {
		for _, u := range old.Snapshot.Users {
			if u.Id == req.Id && u.Role != result.(*corev1alpha1.User).Role {
				auditAction = "CHANGE_ROLE"
				m.endUserSessions(u.Id, "")
			}
		}
	}
	if forceNodeDeletion {
		auditAction = forceDeleteAuditAction
	}
	// A creation names no resource in its request; the record names the one that was made.
	audited := req.Id
	if audited == "" {
		if id, ok := resources.Identity(result); ok {
			audited = id
		}
	}
	s.Audit = boundedAppend(s.Audit, &telemetryv1alpha1.AuditRecord{Id: metav1.NewID(), UserId: req.UserId, Action: auditAction, Resource: req.Resource + "/" + audited, At: metav1.Timestamp(time.Now().UTC())}, 1000)
	if req.Method == "DELETE" {
		return resources.Success(200, &apiv1alpha1.OperationResult{Ok: true}), true
	}
	status := 200
	if req.Method == "POST" {
		status = 201
	}
	return resources.Success(status, result), true
}

// ensurePipelineSecret gives a pipeline the key that its nodes sign what they send each other with,
// when it has none: 256 random bits, as a node token has, made once and kept for as long as the
// pipeline is. Two identifiers that are made to be unique and ordered hold at most 124 random bits
// between them, the rest being time, version and variant.
func (m *Manager) ensurePipelineSecret(id string) error {
	if m.state.PipelineSecrets[id] != "" {
		return nil
	}
	secret, err := pki.NewToken()
	if err != nil {
		return errors.New("generate pipeline secret failed")
	}
	m.state.PipelineSecrets[id] = secret
	return nil
}

// endSessionsAfterUserWrite ends the sessions that a write to a user takes the ground of. A user who
// is disabled or deleted has none left, so that enabling them again does not give back what they had
// when they were refused. When the password is changed the sessions of the user end, except the one
// that makes the request: whoever has the old password, or a session that was made with it, is shut
// out, and a user who changes their own password has just shown that they have the new one.
func (m *Manager) endSessionsAfterUserWrite(req *runtimev1alpha1.Request, before statemodel.State) {
	if req.Method != http.MethodPut && req.Method != http.MethodDelete {
		return
	}
	enabled := func(users []*corev1alpha1.User) bool {
		return slices.ContainsFunc(users, func(user *corev1alpha1.User) bool { return user.Id == req.Id && user.Enabled })
	}
	switch {
	case req.Method == http.MethodDelete, enabled(before.Snapshot.Users) && !enabled(m.state.Snapshot.Users):
		m.endUserSessions(req.Id, "")
	case before.UserSecrets[req.Id] != m.state.UserSecrets[req.Id]:
		m.endUserSessions(req.Id, auth.TokenHash(req.SessionId))
	}
}

// endUserSessions ends the sessions of a user, but for the one that is kept.
func (m *Manager) endUserSessions(userID, keep string) {
	for key, session := range m.state.Sessions {
		if session.UserID == userID && key != keep {
			delete(m.state.Sessions, key)
		}
	}
}

func (m *Manager) nodeConfiguration(nodeID string) (*runtimev1alpha1.RuntimeConfig, error) {
	// Only the owner reads this snapshot. Archive and return independent copies.
	s := m.state.Snapshot
	cfg := &runtimev1alpha1.RuntimeConfig{Revision: s.Revision, NodeId: nodeID, Pipelines: []*runtimev1alpha1.PipelineConfig{}, Sources: []*corev1alpha1.DataSource{}}
	authorizedSources := map[string]bool{}
	for _, source := range s.Sources {
		if source.NodeId == nodeID {
			authorizedSources[source.Id] = true
			cfg.Sources = append(cfg.Sources, source.DeepCopy())
		}
	}
	for _, p := range s.Pipelines {
		if !slices.Contains(p.SelectNodes, nodeID) && !slices.Contains(p.ExtractNodes, nodeID) && !slices.Contains(p.LoadNodes, nodeID) {
			continue
		}
		pc, err := m.pipelineConfiguration(p)
		if err != nil {
			return &runtimev1alpha1.RuntimeConfig{}, err
		}
		for _, pair := range pc.Pairs {
			for _, source := range []*corev1alpha1.DataSource{pair.Source, pair.Target} {
				if source.NodeId == nodeID && !authorizedSources[source.Id] {
					authorizedSources[source.Id] = true
					cfg.Sources = append(cfg.Sources, source.DeepCopy())
				}
			}
		}
		cfg.Pipelines = append(cfg.Pipelines, pc)
		m.archivePipelineConfiguration(pc, s.Revision)
		for _, version := range m.state.Configurations {
			if version.Config.Pipeline.Id == p.Id && version.Revision < s.Revision {
				cfg.History = append(cfg.History, version.DeepCopy())
			}
		}
	}
	return cfg, nil
}

func (m *Manager) queueNodeConfigurations() error {
	m.compactConfigurationArchives()
	if err := m.ensureFullSyncConfigurations(); err != nil {
		return err
	}
	m.state.Outbox = slices.DeleteFunc(m.state.Outbox, func(p statemodel.OutboundMessage) bool {
		return p.Kind == runtimev1alpha1.KindConfig && !slices.ContainsFunc(m.state.Snapshot.Nodes, func(n *corev1alpha1.Node) bool { return n.Id == p.NodeID })
	})
	for _, n := range m.state.Snapshot.Nodes {
		if err := m.queueNodeConfiguration(n); err != nil {
			return err
		}
	}
	return nil
}

// queueNodeConfiguration enqueues the configuration for a single node.
//
// A delayed heartbeat requests only its own node's configuration. Keep the
// durable message identity while its revision is awaiting acknowledgment, so
// repeated requests cannot bypass the publisher's in-flight and retry guards.
func (m *Manager) queueNodeConfiguration(n *corev1alpha1.Node) error {
	retainedIndex := -1
	for i, pending := range m.state.Outbox {
		if pending.Kind == runtimev1alpha1.KindConfig && pending.NodeID == n.Id && pending.Revision == m.state.Snapshot.Revision {
			retainedIndex = i
			break
		}
	}
	if retainedIndex >= 0 {
		retained := m.state.Outbox[:0]
		for i, pending := range m.state.Outbox {
			if pending.Kind != runtimev1alpha1.KindConfig || pending.NodeID != n.Id || i == retainedIndex {
				retained = append(retained, pending)
			}
		}
		m.state.Outbox = retained
		return nil
	}
	if err := m.ensureFullSyncConfigurations(); err != nil {
		return err
	}
	cfg, err := m.nodeConfiguration(n.Id)
	if err != nil {
		return err
	}
	if !n.Enabled {
		cfg.Pipelines = []*runtimev1alpha1.PipelineConfig{}
		cfg.Sources = nil
		cfg.History = nil
	}
	e, err := runtimev1alpha1.NewEnvelope(runtimev1alpha1.KindConfig, n.Id, "", cfg.Revision, cfg)
	if err != nil {
		return err
	}
	body, err := e.Encode(m.state.NodeSecrets[n.Id])
	if err != nil {
		return err
	}
	m.state.Outbox = slices.DeleteFunc(m.state.Outbox, func(p statemodel.OutboundMessage) bool {
		return p.Kind == runtimev1alpha1.KindConfig && p.NodeID == n.Id
	})
	m.state.Outbox = append(m.state.Outbox, statemodel.OutboundMessage{ID: e.Id, Route: iproto.NodeRoute(n.Id, runtimev1alpha1.KindConfig), Body: body, NodeID: n.Id, Revision: cfg.Revision, Kind: runtimev1alpha1.KindConfig})
	return nil
}

func (m *Manager) handleCommandRequest(req *runtimev1alpha1.Request) (*runtimev1alpha1.Response, bool) {
	if req.Method != "POST" {
		return resources.Failure(405, "method not allowed"), false
	}
	var cmd = &runtimev1alpha1.Command{}
	if err := resources.DecodeStrict(req.Body, &cmd); err != nil {
		return resources.Failure(400, err.Error()), false
	}
	if cmd.SourceConfig != nil || cmd.Metadata != nil || cmd.FullSync != nil || cmd.SnapshotResume {
		return resources.Failure(400, "command credentials and progress are owned by manager and node"), false
	}
	pendingCount := 0
	for _, c := range m.state.Snapshot.Commands {
		if isActiveCommand(c.Status) {
			pendingCount++
		}
	}
	if pendingCount >= maxPendingCommands {
		return resources.Failure(429, "too many pending commands"), false
	}
	nodeIndex := slices.IndexFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool { return node.Id == req.Id && node.Enabled })
	if nodeIndex < 0 {
		return resources.Failure(404, "enabled node not found"), false
	}
	if !validation.CommandAction(cmd.Action) {
		return resources.Failure(400, "unsupported command action"), false
	}
	if cmd.FullSyncCompletion != "" {
		if !isFullSyncAction(cmd.Action) || !slices.Contains([]string{runtimev1alpha1.FullSyncKeepPaused, runtimev1alpha1.FullSyncStartIncremental}, cmd.FullSyncCompletion) {
			return resources.Failure(400, "invalid full sync completion action"), false
		}
		if !slices.Contains(m.state.Snapshot.Nodes[nodeIndex].GetSystem().GetCapabilities(), runtimev1alpha1.CapabilityBoundedFullSync) {
			return resources.Failure(409, "the select node does not support bounded full sync"), false
		}
	}
	var found bool
	if isKeyAction(cmd.Action) {
		if err := cmd.ValidateKeyArguments(); err != nil {
			return resources.Failure(400, err.Error()), false
		}
	} else if len(cmd.KeyColumns) > 0 || len(cmd.Keys) > 0 {
		return resources.Failure(400, "only key commands carry keys"), false
	}
	if cmd.Action == "restart" {
		// Restart only replays durable work; it must never carry a new position
		// or source selection through the generic command endpoint.
		if !cmd.Position.IsZero() || cmd.SourceId != "" || cmd.Verify != nil || cmd.Schema != "" || cmd.Table != "" {
			return resources.Failure(400, "restart does not accept position or source arguments"), false
		}
		// A node that owns no stage of the pipeline can never acknowledge the
		// restart, which would leave the command PENDING and block the
		// pipeline's position commands and deletion.
		if cmd.PipelineId != "" && !validation.NodeOwnsPipeline(m.state.Snapshot, req.Id, cmd.PipelineId) {
			return resources.Failure(400, "node does not own pipeline"), false
		}
		if cmd.PipelineId != "" && m.restarting(req.Id, cmd.PipelineId) {
			return resources.Failure(409, "pipeline restart is already in progress on this node"), false
		}
		for _, existing := range m.state.Snapshot.Commands {
			if holdsPipeline(existing.Action) && isActiveCommand(existing.Status) && (existing.PipelineId == cmd.PipelineId || cmd.PipelineId == "" && validation.NodeOwnsPipeline(m.state.Snapshot, req.Id, existing.PipelineId)) {
				if isKeyAction(existing.Action) {
					return resources.Failure(409, "wait for the key command before restarting its pipeline"), false
				}
				return resources.Failure(409, "wait for full sync before restarting its pipeline"), false
			}
		}
	}
	if cmd.Action == "cancel-full-sync" {
		running := false
		for _, existing := range m.state.Snapshot.Commands {
			if isFullSyncAction(existing.Action) && isActiveCommand(existing.Status) && existing.PipelineId == cmd.PipelineId && existing.NodeId == req.Id {
				running = true
			}
		}
		if !running {
			return resources.Failure(409, "no active full sync to cancel"), false
		}
	}
	if cmd.Action == "test-source" || strings.HasPrefix(cmd.Action, "list-") {
		found = false
		for _, s := range m.state.Snapshot.Sources {
			if s.Id == cmd.SourceId {
				if s.NodeId == "" || s.NodeId != req.Id {
					return resources.Failure(400, "source command must run on its assigned node"), false
				}
				found = true
			}
		}
		if !found {
			return resources.Failure(400, "source not found"), false
		}
		if cmd.Action == "list-tables" && !metav1.ValidIdentifier(cmd.Schema) || cmd.Action == "list-columns" && (!metav1.ValidIdentifier(cmd.Schema) || !metav1.ValidIdentifier(cmd.Table)) {
			return resources.Failure(400, "metadata query requires valid namespace and table identifiers"), false
		}
	}
	commandRevision := m.state.Snapshot.Revision
	if runtimev1alpha1.PipelineInspection(cmd.Action) || holdsPipeline(cmd.Action) || cmd.Action == "cancel-full-sync" || cmd.Action == "reset-position" || cmd.Action == "delete-position" {
		found = false
		for _, p := range m.state.Snapshot.Pipelines {
			if p.Id == cmd.PipelineId && slices.Contains(p.SelectNodes, req.Id) {
				found = true
				var err error
				switch {
				case runtimev1alpha1.PipelineInspection(cmd.Action):
					if !cmd.Position.IsZero() || cmd.SourceId != "" || cmd.Verify != nil || (cmd.Action == "key-columns" && (!metav1.ValidIdentifier(cmd.Schema) || !metav1.ValidIdentifier(cmd.Table))) || (cmd.Action != "key-columns" && (cmd.Schema != "" || cmd.Table != "")) {
						return resources.Failure(400, "invalid pipeline inspection arguments"), false
					}
					revision, ok := m.pipelineConfigurationRevision(p)
					if !ok || !slices.ContainsFunc(m.state.Snapshot.Nodes, func(node *corev1alpha1.Node) bool {
						if node.Id != req.Id || node.Status != "ONLINE" {
							return false
						}
						applied, _ := m.pipelineConfigurationApplied(node, p.Id, revision)
						return applied
					}) {
						return resources.Failure(409, "采集节点尚未上线或尚未确认管道配置，请稍后重试。"), false
					}
					commandRevision = revision
				case isFullSyncAction(cmd.Action) && cmd.FullSyncCompletion != "" && p.GetParameters().GetServerId() == 0:
					err = errors.New("bounded full sync requires a binlog server id")
				case isFullSyncAction(cmd.Action):
					commandRevision, err = m.ensureFullSyncReady(p)
					if err == nil && cmd.FullSyncCompletion == runtimev1alpha1.FullSyncStartIncremental {
						_, err = m.fullSyncAutoStartChannel(p)
					}
					if err == nil {
						cmd.SnapshotResume = m.snapshotResumeEnabled(p, commandRevision, cmd.FullSyncCompletion != "")
					}
				case isKeyAction(cmd.Action):
					commandRevision, err = m.ensureKeyCommandReady(p, cmd.Action)
				}
				if err != nil {
					return resources.Failure(409, err.Error()), false
				}
			}
		}
		if !found {
			return resources.Failure(400, "node does not own source pipeline"), false
		}
	}
	if cmd.Action == "reset-position" && !validBinlogPosition(cmd.Position) {
		return resources.Failure(400, "请指定有效的 Binlog 文件和偏移量，或填写有效的 GTID 集合。"), false
	}
	if cmd.Action == "delete-position" && !cmd.Position.IsZero() {
		return resources.Failure(400, "delete-position does not accept a binlog position"), false
	}
	if cmd.Action == "reset-position" || cmd.Action == "delete-position" {
		for i := range m.state.Snapshot.Pipelines {
			pipeline := m.state.Snapshot.Pipelines[i]
			if pipeline.Id != cmd.PipelineId {
				continue
			}
			if pipeline.Parameters.SelectorMode != "BINLOG" {
				return resources.Failure(409, "position change requires BINLOG pipeline"), false
			}
			if cmd.Action == "delete-position" {
				stopped := false
				for _, channel := range m.state.Snapshot.Channels {
					if channel.Id == pipeline.ChannelId {
						stopped = channel.Status == "STOP"
						break
					}
				}
				if !stopped {
					return resources.Failure(409, "delete-position requires a STOP channel"), false
				}
			}
			if err := m.ensurePipelineStopped(pipeline); err != nil {
				return resources.Failure(409, err.Error()), false
			}
			if pipeline.Parameters.PositionEpoch == ^uint64(0) {
				return resources.Failure(409, "pipeline position epoch exhausted"), false
			}
			if cmd.Action == "reset-position" {
				pipeline.Parameters.StartPosition = iproto.CloneMessage(cmd.Position)
			} else {
				pipeline.Parameters.StartPosition = &corev1alpha1.Position{}
			}
			pipeline.Parameters.PositionEpoch++
			pipeline.CheckpointInitialized = false
		}
		m.state.Snapshot.Revision++
		commandRevision = m.state.Snapshot.Revision
		if err := m.queueNodeConfigurations(); err != nil {
			return resources.Failure(500, "configuration encoding failed"), false
		}
		action := "RESET_POSITION"
		if cmd.Action == "delete-position" {
			action = "DELETE_POSITION"
		}
		m.state.Snapshot.Audit = boundedAppend(m.state.Snapshot.Audit, &telemetryv1alpha1.AuditRecord{Id: metav1.NewID(), UserId: req.UserId, Action: action, Resource: "pipelines/" + cmd.PipelineId, At: metav1.Timestamp(time.Now().UTC())}, 1000)
	}
	if err := m.queueCommand(cmd, req.Id, req.UserId, commandRevision); err != nil {
		return resources.Failure(500, err.Error()), false
	}
	return resources.Success(202, cmd), true
}

// maxPendingCommands limits the number of unfinished commands.
const maxPendingCommands = 100

// queueCommand makes cmd a command that the node is to carry out. It gives the command its identity and
// its state, signs it for the node, and keeps it with the commands and in the outbox, in the state that the
// caller commits. userID is who asked for it, and none for the Manager itself.
func (m *Manager) queueCommand(cmd *runtimev1alpha1.Command, nodeID, userID string, revision uint64) error {
	cmd.Id = metav1.NewID()
	cmd.NodeId = nodeID
	cmd.Status = "PENDING"
	cmd.Message = ""
	cmd.At = metav1.Timestamp(time.Now().UTC())
	cmd.CompletedAt = nil
	if isFullSyncAction(cmd.Action) {
		cmd.Position = &corev1alpha1.Position{}
		cmd.FullSync = &runtimev1alpha1.FullSyncProgress{Stage: "SCANNING"}
	}
	wireCommand := iproto.CloneMessage(cmd)
	if cmd.Action == "delete-keys" && userID == "" {
		wireCommand.Action = runtimev1alpha1.RepairDeleteKeys
	}
	if cmd.Action == "test-source" || strings.HasPrefix(cmd.Action, "list-") {
		for _, source := range m.state.Snapshot.Sources {
			if source.Id == cmd.SourceId {
				dataSource := iproto.CloneMessage(source)
				wireCommand.SourceConfig = dataSource
			}
		}
	}
	e, err := runtimev1alpha1.NewEnvelope(runtimev1alpha1.KindCommand, nodeID, cmd.PipelineId, revision, wireCommand)
	if err != nil {
		return errors.New("command encoding failed")
	}
	body, err := e.Encode(m.state.NodeSecrets[nodeID])
	if err != nil {
		return errors.New("command signing failed")
	}
	m.state.Outbox = append(m.state.Outbox, statemodel.OutboundMessage{ID: cmd.Id, Route: iproto.NodeRoute(nodeID, runtimev1alpha1.KindCommand), Body: body, NodeID: nodeID, Revision: e.Revision, Kind: runtimev1alpha1.KindCommand, AwaitConfig: cmd.Action == "reset-position" || cmd.Action == "delete-position"})
	m.appendCommand(cmd)
	m.state.Snapshot.Audit = boundedAppend(m.state.Snapshot.Audit, &telemetryv1alpha1.AuditRecord{Id: metav1.NewID(), UserId: userID, Action: strings.ToUpper(strings.ReplaceAll(cmd.Action, "-", "_")), Resource: "commands/" + cmd.Id, At: cmd.At}, 1000)
	return nil
}

// validBinlogFileName reports whether a file name is one that MySQL could have written: an
// extension, if there is one, is a number. The MySQL library that orders positions panics on any
// other name. The node orders such a name without it, but no source has a file of that name to
// start from, so a position that names one is a typo that is better refused here than found when
// the source cannot be read.
func validBinlogFileName(name string) bool {
	i := strings.LastIndexByte(name, '.')
	if i < 0 {
		return true
	}
	_, err := strconv.Atoi(name[i+1:])
	return err == nil
}

func validBinlogPosition(p *corev1alpha1.Position) bool {
	if p.GetFile() != "" && (len(p.GetFile()) >= 256 || strings.ContainsAny(p.GetFile(), "/\\\x00") || p.GetOffset() < 4 || !validBinlogFileName(p.GetFile())) {
		return false
	}
	if p.GetGtid() != "" {
		if len(p.GetGtid()) > 65536 {
			return false
		}
		_, err := mysql.ParseGTIDSet("mysql", p.GetGtid())
		return err == nil
	}
	return p.GetFile() != ""
}

func boundedAppend[T any](values []T, value T, limit int) []T {
	if len(values) >= limit {
		values = append([]T(nil), values[len(values)-limit+1:]...)
	}
	return append(values, value)
}
