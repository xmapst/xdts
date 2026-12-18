package validation

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"xdts.io/mysql/internal/engine"
	"xdts.io/mysql/internal/engine/database"
	"xdts.io/mysql/internal/engine/mapping"
	"xdts.io/mysql/internal/engine/script"
	"xdts.io/mysql/internal/engine/sqlvalue"
	"xdts.io/mysql/internal/iproto"
	"xdts.io/mysql/internal/manager/pki"
	"xdts.io/mysql/internal/manager/resources"
	statemodel "xdts.io/mysql/internal/manager/state"
	"xdts.io/mysql/internal/mesh"
	"xdts.io/mysql/internal/topology"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	metav1 "xdts.io/mysql/proto/meta/v1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// NormalizePipelineNodes fills extraction from validated explicit source ownership.
func NormalizePipelineNodes(p *corev1alpha1.Pipeline) error {
	if len(p.SelectNodes) != 1 || len(p.LoadNodes) != 1 {
		return errors.New("pipeline requires exactly one select node and one load node")
	}
	if len(p.ExtractNodes) != 0 && !slices.Equal(p.ExtractNodes, p.SelectNodes) {
		return errors.New("pipeline extraction must run on its select node")
	}
	p.ExtractNodes = append([]string(nil), p.SelectNodes...)
	return nil
}

// Snapshot validates complete resource identities, references, ownership and active configuration.
func Snapshot(s *runtimev1alpha1.Snapshot) error {
	for _, command := range s.Commands {
		if !CommandAction(command.Action) {
			return errors.New("unsupported persisted command action")
		}
	}
	checks := []error{resources.UniqueIDs(s.Roles), resources.UniqueIDs(s.Scripts), resources.UniqueIDs(s.Nodes), resources.UniqueIDs(s.Sources), resources.UniqueIDs(s.Channels), resources.UniqueIDs(s.Pipelines), resources.UniqueIDs(s.Mappings), resources.UniqueIDs(s.Users)}
	for _, err := range checks {
		if err != nil {
			return err
		}
	}
	for _, err := range []error{
		statemodel.ValidateUniqueNames(s.Mappings, func(v *corev1alpha1.Mapping) string { return v.Name }, "mapping"),
		statemodel.ValidateUniqueNames(s.Scripts, func(v *corev1alpha1.Script) string { return v.Name }, "script"),
		statemodel.ValidateUniqueNames(s.Nodes, func(v *corev1alpha1.Node) string { return v.Name }, "node"),
		statemodel.ValidateUniqueNames(s.Sources, func(v *corev1alpha1.DataSource) string { return v.Name }, "data source"),
		statemodel.ValidateUniqueNames(s.Channels, func(v *corev1alpha1.Channel) string { return v.Name }, "channel"),
		statemodel.ValidateUniqueNames(s.Pipelines, func(v *corev1alpha1.Pipeline) string { return v.Name }, "pipeline"),
	} {
		if err != nil {
			return err
		}
	}
	if err := storedText(s); err != nil {
		return err
	}
	nodes := map[string]*corev1alpha1.Node{}
	sources := map[string]*corev1alpha1.DataSource{}
	channels := map[string]*corev1alpha1.Channel{}
	pipelines := map[string]*corev1alpha1.Pipeline{}
	scripts := make(map[string]bool, len(s.Scripts))
	for _, value := range s.Scripts {
		if strings.TrimSpace(value.Name) == "" || len(value.Name) > 512 {
			return errors.New("script name is required and must not exceed 512 bytes")
		}
		if _, err := script.New(value, sqlvalue.Codec{}); err != nil {
			return err
		}
		scripts[value.Id] = true
	}
	for _, n := range s.Nodes {
		if err := mesh.ValidateRelayPolicy(n.Id, n.RelayPolicy, n.Relays); err != nil {
			return fmt.Errorf("node %q: %w", n.Name, err)
		}
		if _, err := pki.ValidateEndpoint(n.Advertise); err != nil {
			return err
		}
		if err := pki.ValidateListen(n.Listen); err != nil {
			return err
		}
		if err := NodeSystemInfo(n.System); err != nil {
			return err
		}
		if strings.TrimSpace(n.Name) == "" {
			return errors.New("node name is required")
		}
		nodes[n.Id] = n
	}
	for _, n := range s.Nodes {
		for _, relayID := range n.Relays {
			if _, ok := nodes[relayID]; !ok {
				return fmt.Errorf("node %s requires relay %s to be registered", n.Id, relayID)
			}
		}
	}
	for _, source := range s.Sources {
		if _, ok := nodes[source.NodeId]; !ok {
			return errors.New("source requires an existing owner node")
		}
		if err := database.ValidateSource(source); err != nil {
			return err
		}
		if strings.TrimSpace(source.Name) == "" {
			return errors.New("source name is required")
		}
		if source.Host == "" || source.Port < 1 || source.Port > 65535 || source.Username == "" {
			return errors.New("source connection fields are incomplete")
		}
		if len(source.Password) > 4096 {
			return errors.New("source password exceeds size limit")
		}
		if !slices.Contains([]string{"utf8", "utf8mb4", "gbk", "latin1", ""}, source.Charset) {
			return errors.New("unsupported source charset")
		}
		sources[source.Id] = source
	}
	for _, c := range s.Channels {
		if c.Name == "" || !slices.Contains([]string{"START", "PAUSE", "STOP"}, c.Status) {
			return errors.New("invalid channel name or status")
		}
		if !slices.Contains([]string{"FIELD", "ROW"}, c.SyncMode) || !slices.Contains([]string{"BASE", "MEDIA", "STORE"}, c.SyncConsistency) {
			return errors.New("invalid synchronization mode")
		}
		if c.Home {
			return errors.New("home must be configured on pipeline parameters")
		}
		if c.RemedyDelaySeconds < 0 || c.RemedyDelaySeconds > 86400 {
			return errors.New("remedy delay must be between zero and 86400 seconds")
		}
		channels[c.Id] = c
	}
	for _, p := range s.Pipelines {
		if p.Parameters == nil {
			return errors.New("pipeline parameters are required")
		}
		if err := p.ValidateNodes(); err != nil {
			return err
		}
		if _, ok := channels[p.ChannelId]; !ok {
			return errors.New("pipeline channel does not exist or remains referenced")
		}
		if p.Name == "" {
			return errors.New("pipeline name is required")
		}
		if p.SourceId == "" || p.TargetId == "" {
			return errors.New("pipeline requires explicit source and target data sources")
		}
		source, a := sources[p.SourceId]
		target, b := sources[p.TargetId]
		if !a || !b {
			return errors.New("pipeline source or target does not exist or remains referenced")
		}
		if source.NodeId != p.SelectNodes[0] || target.NodeId != p.LoadNodes[0] {
			return errors.New("pipeline nodes must match source and target owners")
		}
		for _, id := range append(append(append([]string{}, p.SelectNodes...), p.ExtractNodes...), p.LoadNodes...) {
			if _, ok := nodes[id]; !ok {
				return errors.New("pipeline node does not exist or remains referenced")
			}
		}
		if p.Parameters.SelectorMode != "BINLOG" {
			return errors.New("unsupported selector mode")
		}
		if p.Parameters.BatchSize < 1 || p.Parameters.BatchSize > 100000 || p.Parameters.Parallelism < 1 || p.Parameters.Parallelism > 128 || p.Parameters.PollIntervalMs < 10 || p.Parameters.PollIntervalMs > 60000 || p.Parameters.RetryLimit < 0 || p.Parameters.RetryLimit > 100 {
			return errors.New("pipeline parameters exceed allowed bounds")
		}
		if !slices.Contains([]string{"UPSERT", "STRICT", "ERROR", "IGNORE", "OVERWRITE", "LUA"}, p.Parameters.ConflictPolicy) {
			return errors.New("unsupported conflict policy")
		}
		if p.Parameters.LoadBatchSize < 0 || p.Parameters.LoadBatchSize > 10000 {
			return errors.New("load batch size must be 0 for the default or between 1 and 10000")
		}
		pipelines[p.Id] = p
	}
	if _, err := topology.Analyze(s.Pipelines); err != nil {
		return err
	}
	for _, value := range s.Mappings {
		if err := Mapping(s, value); err != nil {
			return err
		}
	}
	for _, p := range s.Pipelines {
		selected, err := s.ResolveMappings(p)
		if err != nil {
			return err
		}
		pc := &runtimev1alpha1.PipelineConfig{Pipeline: p, Channel: channels[p.ChannelId]}
		rules, err := mapping.ExpandAll(selected)
		if err != nil {
			return err
		}
		for _, rule := range rules {
			if p.Parameters.SyncDdl && len(rule.Columns) != 0 {
				return errors.New("ddl requires a mapping without column filtering")
			}
			resolved, err := s.ResolvePairScript(rule)
			if err != nil {
				return err
			}
			pc.Pairs = append(pc.Pairs, &runtimev1alpha1.PairConfig{Pair: rule, Script: resolved, Source: sources[p.SourceId], Target: sources[p.TargetId]})
		}
		if err := engine.Validate(pc); err != nil {
			return err
		}
	}

	if err := statemodel.ValidateUniqueNames(s.Roles, func(v *corev1alpha1.AccessRole) string { return v.Name }, "role"); err != nil {
		return err
	}
	roles := map[string]bool{"ADMIN": true, "OPERATOR": true, "VIEWER": true}
	for _, r := range s.Roles {
		if err := AccessRole(r); err != nil {
			return err
		}
		roles[r.Id] = true
	}
	adminCount := 0
	names := make(usernameSet, len(s.Users))
	for _, u := range s.Users {
		if len(u.Username) > 128 || !roles[u.Role] {
			return errors.New("invalid user")
		}
		if err := names.add(u.Username); err != nil {
			return err
		}
		if u.Enabled && u.Role == "ADMIN" {
			adminCount++
		}
	}
	if adminCount == 0 {
		return errors.New("at least one enabled administrator is required")
	}
	for _, c := range s.Channels {
		if c.Status != "START" {
			continue
		}
		count := 0
		for _, p := range s.Pipelines {
			if p.Parameters == nil {
				return errors.New("pipeline parameters are required")
			}
			if p.ChannelId != c.Id {
				continue
			}
			count++
			if p.SourceId == "" || p.TargetId == "" {
				return errors.New("bind pipeline source and target before starting the channel")
			}
			if len(p.SelectNodes) == 0 || len(p.LoadNodes) == 0 {
				return errors.New("running pipeline requires select and load nodes")
			}
			for _, id := range append(append([]string{}, p.SelectNodes...), p.LoadNodes...) {
				if !iproto.MessageOrEmpty(nodes[id]).Enabled {
					return errors.New("running pipeline requires enabled nodes")
				}
			}
			if p.Parameters.SelectorMode == "BINLOG" && p.Parameters.ServerId == 0 {
				return errors.New("binlog pipeline requires a server id")
			}
		}
		if count == 0 {
			return errors.New("running channel requires at least one pipeline")
		}
	}
	return nil
}

// NodeOwnsPipeline checks whether a node is assigned any explicit pipeline stage.
func NodeOwnsPipeline(s *runtimev1alpha1.Snapshot, nodeID, pipelineID string) bool {
	for _, p := range s.Pipelines {
		if p.Parameters == nil {
			return false
		}
		if p.Id == pipelineID && (slices.Contains(p.SelectNodes, nodeID) || slices.Contains(p.ExtractNodes, nodeID) || slices.Contains(p.LoadNodes, nodeID)) {
			return true
		}
	}
	return false
}

// MetricReport validates a cumulative stream identity and bounded observation fields.
func MetricReport(v *telemetryv1alpha1.Metric) error {
	if v.Cumulative == nil || !statemodel.ValidUUID(v.CounterEpoch) || v.CounterSequence == 0 || !v.Cumulative.Valid() || !v.Cumulative.AtLeast(v.Counters()) || !slices.Contains([]string{"select", "extract", "transform", "load", "dry-run"}, strings.ToLower(v.Stage)) {
		return errors.New("invalid cumulative metric counters")
	}
	if v.Skipped < 0 || v.Selected < 0 || v.Extracted < 0 || v.Transformed < 0 || v.Loaded < 0 || v.Failed < 0 || v.Bytes < 0 || v.DelayMs < 0 || v.QueueDelayMs < 0 || v.ApplyDelayMs < 0 || v.PositionGap < 0 || v.SelectMs < 0 || v.ExtractMs < 0 || v.TransformMs < 0 || v.LoadMs < 0 {
		return fmt.Errorf("negative metric rejected")
	}
	// A wildcard source transaction may touch more than 10000 tables. Keep
	// all details that fit the report's existing wire budget.
	if proto.Size(v) > runtimev1alpha1.MaxWireSize {
		return errors.New("metric report exceeds wire size limit")
	}
	for _, table := range v.Tables {
		if !metav1.ValidID(table.PairId) || table.Rows < 0 || table.Inserted < 0 || table.Updated < 0 || table.Deleted < 0 || table.Bytes < 0 {
			return errors.New("invalid table metric")
		}
	}
	return nil
}

// NodeSystemInfo rejects invalid node system observations.
func NodeSystemInfo(info *corev1alpha1.SystemInfo) error {
	if info == nil {
		return nil
	}
	if len(info.Os) > 64 || len(info.Architecture) > 64 || len(info.Version) > 128 || strings.ContainsAny(info.Os+info.Architecture+info.Version, "\x00\r\n") || info.Cpus < 1 || info.Cpus > 1048576 || info.Goroutines < 0 || info.Goroutines > 1000000000 || info.Workers < 0 || info.Workers > 1000000 || info.UptimeSeconds < 0 || info.UptimeSeconds > 31557600000 || info.HeapAlloc > info.HeapSys || info.HeapSys > 1<<60 {
		return errors.New("invalid system metric bounds")
	}
	if len(info.Capabilities) > maxNodeCapabilities {
		return errors.New("invalid node capabilities")
	}
	for _, capability := range info.Capabilities {
		if !validNodeCapability(capability) {
			return errors.New("invalid node capabilities")
		}
	}
	return nil
}

// The words with which a node declares what it can do are short names, and a node declares few of them.
const (
	maxNodeCapabilities    = 16
	maxNodeCapabilityBytes = 64
)

// validNodeCapability reports whether text is a word that a node may declare: lower case letters, digits and the
// signs . _ -, from a letter, so that nothing that a node says can be taken for anything but a name.
func validNodeCapability(text string) bool {
	if text == "" || len(text) > maxNodeCapabilityBytes || text[0] < 'a' || text[0] > 'z' {
		return false
	}
	for i := 0; i < len(text); i++ {
		c := text[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '.' && c != '_' && c != '-' {
			return false
		}
	}
	return true
}
