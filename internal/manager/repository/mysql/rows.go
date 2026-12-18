package mysql

import (
	"encoding/json"
	"time"
	"uuid"

	"gorm.io/gorm"

	statemodel "xdts.io/mysql/internal/manager/state"
	apiv1alpha1 "xdts.io/mysql/proto/api/v1alpha1"
	corev1alpha1 "xdts.io/mysql/proto/core/v1alpha1"
	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
	telemetryv1alpha1 "xdts.io/mysql/proto/telemetry/v1alpha1"
)

// RowBase exposes the primary key and ordering fields required by GORM embeddings.
// +k8s:deepcopy-gen=true
type RowBase struct {
	ID        uuid.UUID `gorm:"serializer:xdts_uuid;type:binary(16);primaryKey;autoIncrement:false"`
	RecordKey string    `gorm:"type:varbinary(512);not null;uniqueIndex"`
	Sequence  uint64    `gorm:"not null;index"`
	CreatedAt time.Time
	UpdatedAt time.Time
	DeletedAt gorm.DeletedAt `gorm:"index"`
}

func (r *RowBase) ormBase() *RowBase { return r }

// Row exposes persistence identity and an independently owned generated copy.
type Row interface {
	DeepCopyRow() Row
	ormBase() *RowBase
	TableName() string
}

// NodeRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type NodeRow struct {
	RowBase
	ResourceID         string                   `gorm:"type:varbinary(80);not null;uniqueIndex"`
	Name               string                   `gorm:"type:varchar(512);not null"`
	NameKey            string                   `gorm:"type:varbinary(512);not null;uniqueIndex"`
	Description        string                   `gorm:"type:text"`
	Enabled            bool                     `gorm:"not null"`
	Token              string                   `gorm:"type:text"`
	Advertise          string                   `gorm:"type:varchar(512)"`
	Listen             string                   `gorm:"type:varchar(512)"`
	RelayPolicy        string                   `gorm:"type:varchar(16)"`
	Relays             []string                 `gorm:"serializer:xdts_json;type:json"`
	Status             string                   `gorm:"type:varchar(32);index"`
	LastSeen           *time.Time               `gorm:"precision:6"`
	LastSeenNanosecond uint16                   `gorm:"not null"`
	ConfigRevision     uint64                   `gorm:"not null"`
	System             *corev1alpha1.SystemInfo `gorm:"serializer:xdts_json;type:json"`
}

// TableName selects the table for node settings and observed runtime information.
func (*NodeRow) TableName() string { return "xdts_node" }

// DataSourceRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type DataSourceRow struct {
	RowBase
	ResourceID  string            `gorm:"type:varbinary(80);not null;uniqueIndex"`
	NodeID      string            `gorm:"type:varbinary(80);not null;default:'';index"`
	Name        string            `gorm:"type:varchar(512);not null"`
	NameKey     string            `gorm:"type:varbinary(512);not null;uniqueIndex"`
	Host        string            `gorm:"type:varchar(512);not null"`
	Port        int               `gorm:"not null"`
	Username    string            `gorm:"type:varchar(512);not null"`
	Password    string            `gorm:"type:text"`
	Charset     string            `gorm:"type:varchar(64)"`
	TLS         bool              `gorm:"not null"`
	Properties  map[string]string `gorm:"serializer:xdts_json;type:json"`
	Description string            `gorm:"type:text"`
}

// TableName selects the table for database endpoint settings and node ownership.
func (*DataSourceRow) TableName() string { return "xdts_endpoint" }

// ChannelRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type ChannelRow struct {
	RowBase
	ResourceID         string `gorm:"type:varbinary(80);not null;uniqueIndex"`
	Name               string `gorm:"type:varchar(512);not null"`
	NameKey            string `gorm:"type:varbinary(512);not null;uniqueIndex"`
	Description        string `gorm:"type:text"`
	Status             string `gorm:"type:varchar(32);index"`
	SyncMode           string `gorm:"type:varchar(32)"`
	SyncConsistency    string `gorm:"type:varchar(32)"`
	EnableRemedy       bool   `gorm:"not null"`
	Home               bool   `gorm:"not null"`
	RemedyDelaySeconds int    `gorm:"not null"`
}

// TableName selects the table for channel settings and desired synchronization state.
func (*ChannelRow) TableName() string { return "xdts_channel" }

// PipelineRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type PipelineRow struct {
	RowBase
	ResourceID            string                           `gorm:"type:varbinary(80);not null;uniqueIndex"`
	ChannelID             string                           `gorm:"type:varbinary(80);not null;index"`
	SourceID              string                           `gorm:"type:varbinary(80);not null;default:'';index"`
	MappingIDs            []string                         `gorm:"serializer:xdts_json;type:json"`
	TargetID              string                           `gorm:"type:varbinary(80);not null;default:'';index"`
	Name                  string                           `gorm:"type:varchar(512);not null"`
	NameKey               string                           `gorm:"type:varbinary(512);not null;uniqueIndex"`
	Description           string                           `gorm:"type:text"`
	SelectNodes           []string                         `gorm:"serializer:xdts_json;type:json"`
	ExtractNodes          []string                         `gorm:"serializer:xdts_json;type:json"`
	LoadNodes             []string                         `gorm:"serializer:xdts_json;type:json"`
	Parameters            *corev1alpha1.PipelineParameters `gorm:"serializer:xdts_json;type:json"`
	CheckpointInitialized bool                             `gorm:"not null"`
}

// TableName selects the table for pipeline endpoints, stage assignments and parameters.
func (*PipelineRow) TableName() string { return "xdts_pipeline" }

// MappingRow stores an independent named configuration and its table rules.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type MappingRow struct {
	RowBase
	ResourceID  string                     `gorm:"type:varbinary(80);not null;uniqueIndex"`
	Name        string                     `gorm:"type:varchar(512);not null"`
	NameKey     string                     `gorm:"type:varbinary(512);not null;uniqueIndex"`
	SourceTable *corev1alpha1.TableConfig  `gorm:"serializer:xdts_json;type:json"`
	TargetTable *corev1alpha1.TableConfig  `gorm:"serializer:xdts_json;type:json"`
	ColumnMode  string                     `gorm:"type:varchar(16)"`
	Columns     []*corev1alpha1.ColumnPair `gorm:"serializer:xdts_json;type:json"`
	PullWeight  int64                      `gorm:"not null"`
	PushWeight  int64                      `gorm:"not null"`
	ScriptID    string                     `gorm:"type:varbinary(80);index"`
	Description string                     `gorm:"type:text"`
}

// TableName selects the table for reusable mapping configurations.
func (*MappingRow) TableName() string { return "xdts_mapping" }

// AlarmRuleRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type AlarmRuleRow struct {
	RowBase
	ResourceID      string  `gorm:"type:varbinary(80);not null;uniqueIndex"`
	PipelineID      string  `gorm:"type:varbinary(80);not null;index"`
	Name            string  `gorm:"type:varchar(512);not null"`
	MonitorName     string  `gorm:"type:varchar(64);index"`
	Receiver        string  `gorm:"type:text"`
	Description     string  `gorm:"type:text"`
	Threshold       float64 `gorm:"not null"`
	IntervalSeconds int     `gorm:"not null"`
	Enabled         bool    `gorm:"not null"`
	AutoRecovery    bool    `gorm:"not null"`
	Match           string  `gorm:"type:text"`
	Periods         string  `gorm:"type:varchar(256)"`

	RecoveryThreshold int `gorm:"not null"`
	RecoveryLimit     int `gorm:"not null"`
}

// TableName selects the table for alarm rules and their thresholds.
func (*AlarmRuleRow) TableName() string { return "xdts_alert_rule" }

// ConsistencyCheckRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type ConsistencyCheckRow struct {
	RowBase
	ResourceID      string   `gorm:"type:varbinary(80);not null;uniqueIndex"`
	PipelineID      string   `gorm:"type:varbinary(80);not null;index"`
	Name            string   `gorm:"type:varchar(512);not null"`
	Description     string   `gorm:"type:text"`
	Enabled         bool     `gorm:"not null"`
	IntervalSeconds int64    `gorm:"not null"`
	RecheckSeconds  int64    `gorm:"not null"`
	MaxRows         int64    `gorm:"not null"`
	Include         []string `gorm:"serializer:xdts_json;type:json"`
	Exclude         []string `gorm:"serializer:xdts_json;type:json"`
	ConsistencyMode string   `gorm:"type:varchar(32)"`
	AutoRepair      bool     `gorm:"not null"`
	RepairDelete    bool     `gorm:"not null"`
	RepairLimit     int64    `gorm:"not null"`
}

// TableName selects the table for the consistency checks that a person wrote.
func (*ConsistencyCheckRow) TableName() string { return "xdts_consistency_check" }

// ConsistencyStateRow stores a SQL projection owned by the manager repository. The problems and the running cycle
// of a check are columns of its row, so that a cycle that goes on across a restart is read back with it.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type ConsistencyStateRow struct {
	RowBase
	ResourceID               string                                  `gorm:"type:varbinary(80);not null;uniqueIndex"`
	PipelineID               string                                  `gorm:"type:varbinary(80);not null;index"`
	Status                   string                                  `gorm:"type:varchar(32);index"`
	LastCycleAt              *time.Time                              `gorm:"precision:6"`
	LastCycleAtNanosecond    uint16                                  `gorm:"not null"`
	LastCycleMs              int64                                   `gorm:"not null"`
	NextCycleAt              *time.Time                              `gorm:"precision:6;index"`
	NextCycleAtNanosecond    uint16                                  `gorm:"not null"`
	NextRecheckAt            *time.Time                              `gorm:"precision:6"`
	NextRecheckAtNanosecond  uint16                                  `gorm:"not null"`
	Counts                   *telemetryv1alpha1.ConsistencyCounts    `gorm:"serializer:xdts_json;type:json"`
	BadStreak                int64                                   `gorm:"not null"`
	Message                  string                                  `gorm:"type:text"`
	ConfigRevision           uint64                                  `gorm:"not null"`
	Problems                 []*telemetryv1alpha1.ConsistencyProblem `gorm:"serializer:xdts_json;type:json"`
	Cycle                    *telemetryv1alpha1.ConsistencyCycle     `gorm:"serializer:xdts_json;type:json"`
	Truncated                bool                                    `gorm:"not null"`
	NextRepairAt             *time.Time                              `gorm:"precision:6"`
	NextRepairAtNanosecond   uint16                                  `gorm:"not null"`
	RepairWindowAt           *time.Time                              `gorm:"precision:6"`
	RepairWindowAtNanosecond uint16                                  `gorm:"not null"`
	RepairSent               int64                                   `gorm:"not null"`
}

// TableName selects the table for what each consistency check knows now.
func (*ConsistencyStateRow) TableName() string { return "xdts_consistency_state" }

// ConsistencyResultRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type ConsistencyResultRow struct {
	RowBase
	ResourceID           string                                 `gorm:"type:varbinary(80);not null;uniqueIndex"`
	CheckID              string                                 `gorm:"type:varbinary(80);not null;index"`
	PipelineID           string                                 `gorm:"type:varbinary(80);not null;index"`
	Kind                 string                                 `gorm:"type:varchar(16)"`
	Manual               bool                                   `gorm:"not null"`
	Status               string                                 `gorm:"type:varchar(32);index"`
	StartedAt            *time.Time                             `gorm:"precision:6;index"`
	StartedAtNanosecond  uint16                                 `gorm:"not null"`
	FinishedAt           *time.Time                             `gorm:"precision:6"`
	FinishedAtNanosecond uint16                                 `gorm:"not null"`
	DurationMs           int64                                  `gorm:"not null"`
	Counts               *telemetryv1alpha1.ConsistencyCounts   `gorm:"serializer:xdts_json;type:json"`
	SelectNodeID         string                                 `gorm:"type:varbinary(80)"`
	LoadNodeID           string                                 `gorm:"type:varbinary(80)"`
	Message              string                                 `gorm:"type:text"`
	Samples              []*telemetryv1alpha1.ConsistencySample `gorm:"serializer:xdts_json;type:json"`
	RepairCommands       int64                                  `gorm:"not null"`
	RepairKeys           int64                                  `gorm:"not null"`
}

// TableName selects the table for the records of the cycles of the consistency checks.
func (*ConsistencyResultRow) TableName() string { return "xdts_consistency_result" }

// AccessRoleRow stores custom role grants in the manager's database.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type AccessRoleRow struct {
	RowBase
	ResourceID  string            `gorm:"type:varbinary(80);not null;uniqueIndex"`
	Name        string            `gorm:"type:varchar(512);not null"`
	NameKey     string            `gorm:"type:varbinary(512);not null;uniqueIndex"`
	Description string            `gorm:"type:text"`
	Permissions map[string]string `gorm:"serializer:xdts_json;type:longtext"`
}

// TableName returns the table storing custom access roles.
func (*AccessRoleRow) TableName() string { return "xdts_access_role" }

// UserRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type UserRow struct {
	RowBase
	ResourceID string `gorm:"type:varbinary(80);not null;uniqueIndex"`
	Username   string `gorm:"type:varbinary(512);not null;uniqueIndex"`
	Password   string `gorm:"type:text"`
	Role       string `gorm:"type:varchar(80);index"`
	RealName   string `gorm:"type:varchar(512)"`
	Department string `gorm:"type:varchar(512)"`
	Enabled    bool   `gorm:"not null"`
}

// TableName selects the table for user profiles and permissions.
func (*UserRow) TableName() string { return "xdts_user" }

// NodeStatusRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type NodeStatusRow struct {
	RowBase
	Epoch        uint64                 `gorm:"not null"`
	Generation   uint64                 `gorm:"not null"`
	Leadership   string                 `gorm:"type:varbinary(128)"`
	NodeID       string                 `gorm:"type:varbinary(80);index"`
	PipelineID   string                 `gorm:"type:varbinary(80);index"`
	Stage        string                 `gorm:"type:varchar(32);index"`
	Status       string                 `gorm:"type:varchar(32);index"`
	Message      string                 `gorm:"type:text"`
	Position     *corev1alpha1.Position `gorm:"embedded;embeddedPrefix:position_"`
	At           *time.Time             `gorm:"precision:6;index"`
	AtNanosecond uint16                 `gorm:"not null"`
	// PositionAt is when Position last changed, see NodeStatus.
	PositionAt           *time.Time `gorm:"precision:6"`
	PositionAtNanosecond uint16     `gorm:"not null"`

	ConfigRevision        uint64 `gorm:"not null;default:0"`
	AppliedConfigRevision uint64 `gorm:"not null;default:0"`
	BlockingBatchID       string `gorm:"type:varbinary(80)"`
}

// TableName selects the table for the latest pipeline stage observations.
func (*NodeStatusRow) TableName() string { return "xdts_status" }

// MetricRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type MetricRow struct {
	QueueDelayMS   int64
	ApplyDelayMS   int64
	HasQueueDelay  bool
	HasApplyDelay  bool
	PositionGap    int64
	HasPositionGap bool
	LoopFiltered   uint64
	RowBase
	CounterEpoch    string                            `gorm:"type:varbinary(80)"`
	CounterSequence uint64                            `gorm:"not null"`
	Cumulative      *telemetryv1alpha1.MetricCounters `gorm:"serializer:xdts_json;type:json"`
	Skipped         int64                             `gorm:"not null"`
	Stage           string                            `gorm:"type:varchar(32);index"`
	Tables          []*telemetryv1alpha1.TableMetric  `gorm:"serializer:xdts_json;type:json"`
	NodeID          string                            `gorm:"type:varbinary(80);index"`
	PipelineID      string                            `gorm:"type:varbinary(80);index"`
	Selected        int64                             `gorm:"not null"`
	Extracted       int64                             `gorm:"not null"`
	Transformed     int64                             `gorm:"not null"`
	Loaded          int64                             `gorm:"not null"`
	Failed          int64                             `gorm:"not null"`
	Bytes           int64                             `gorm:"not null"`
	DelayMS         int64                             `gorm:"not null"`
	SelectMS        int64                             `gorm:"not null"`
	ExtractMS       int64                             `gorm:"not null"`
	TransformMS     int64                             `gorm:"not null"`
	LoadMS          int64                             `gorm:"not null"`
	At              *time.Time                        `gorm:"precision:6;index"`
	AtNanosecond    uint16                            `gorm:"not null"`
}

// TableName selects the table for retained pipeline metric samples.
func (*MetricRow) TableName() string { return "xdts_metrics" }

// MetricTotalRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type MetricTotalRow struct {
	RowBase
	NodeID          string     `gorm:"type:varbinary(80);index"`
	PipelineID      string     `gorm:"type:varbinary(80);index"`
	Stage           string     `gorm:"type:varchar(32);index"`
	CounterEpoch    string     `gorm:"type:varbinary(80);not null"`
	CounterSequence uint64     `gorm:"not null"`
	Selected        int64      `gorm:"not null"`
	Extracted       int64      `gorm:"not null"`
	Transformed     int64      `gorm:"not null"`
	Loaded          int64      `gorm:"not null"`
	Failed          int64      `gorm:"not null"`
	Skipped         int64      `gorm:"not null"`
	Bytes           int64      `gorm:"not null"`
	DelayMS         int64      `gorm:"not null"`
	At              *time.Time `gorm:"precision:6;index"`
	AtNanosecond    uint16     `gorm:"not null"`
}

// TableName selects the table for cumulative metric high water marks by runtime epoch.
func (*MetricTotalRow) TableName() string { return "xdts_metric_total" }

// LogRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type LogRow struct {
	RowBase
	ResourceID   string            `gorm:"type:varbinary(80);not null;uniqueIndex"`
	NodeID       string            `gorm:"type:varbinary(80);index"`
	PipelineID   string            `gorm:"type:varbinary(80);index"`
	Level        string            `gorm:"type:varchar(32);index"`
	Message      string            `gorm:"type:longtext"`
	Fields       map[string]string `gorm:"serializer:xdts_json;type:json"`
	At           *time.Time        `gorm:"precision:6;index"`
	AtNanosecond uint16            `gorm:"not null"`
}

// TableName selects the table for retained node log records.
func (*LogRow) TableName() string { return "xdts_logs" }

// AlarmRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type AlarmRow struct {
	RowBase
	ResourceID   string     `gorm:"type:varbinary(80);not null;uniqueIndex"`
	RuleID       string     `gorm:"type:varbinary(80);index"`
	PipelineID   string     `gorm:"type:varbinary(80);index"`
	Message      string     `gorm:"type:text"`
	Value        float64    `gorm:"not null"`
	Recovered    bool       `gorm:"not null"`
	At           *time.Time `gorm:"precision:6;index"`
	AtNanosecond uint16     `gorm:"not null"`
}

// TableName selects the table for alarm trigger and recovery history.
func (*AlarmRow) TableName() string { return "xdts_alert" }

// CommandRow stores a SQL projection owned by the manager repository. Schema, the database that a
// metadata command asks about, is stored in the column named namespace: it keeps that name, which
// needs no quoting, where schema is a reserved word in MySQL.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type CommandRow struct {
	RowBase
	ResourceID            string                            `gorm:"type:varbinary(80);not null;uniqueIndex"`
	NodeID                string                            `gorm:"type:varbinary(80);index"`
	PipelineID            string                            `gorm:"type:varbinary(80);index"`
	SourceID              string                            `gorm:"type:varbinary(80);index"`
	Action                string                            `gorm:"type:varchar(64);index"`
	Schema                string                            `gorm:"column:namespace;type:varchar(512)"`
	Table                 string                            `gorm:"type:varchar(512)"`
	Position              *corev1alpha1.Position            `gorm:"embedded;embeddedPrefix:position_"`
	Status                string                            `gorm:"type:varchar(32);index"`
	Message               string                            `gorm:"type:text"`
	At                    *time.Time                        `gorm:"precision:6;index"`
	AtNanosecond          uint16                            `gorm:"not null"`
	CompletedAt           *time.Time                        `gorm:"precision:6"`
	CompletedAtNanosecond uint16                            `gorm:"not null"`
	FullSync              *runtimev1alpha1.FullSyncProgress `gorm:"serializer:xdts_json;type:json"`
	FullSyncCompletion    string                            `gorm:"type:varchar(32)"`
	Metadata              *runtimev1alpha1.MetadataResult   `gorm:"serializer:xdts_json;type:json"`
	SourceConfig          *corev1alpha1.DataSource          `gorm:"serializer:xdts_json;type:json"`
	KeyColumns            []string                          `gorm:"serializer:xdts_json;type:json"`
	Keys                  []*runtimev1alpha1.KeyTuple       `gorm:"serializer:xdts_json;type:json"`
	Verify                *runtimev1alpha1.VerifyRequest    `gorm:"serializer:xdts_json;type:json"`
}

// TableName selects the table for node commands and observed execution results.
func (*CommandRow) TableName() string { return "xdts_command" }

// AuditRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type AuditRow struct {
	RowBase
	ResourceID   string     `gorm:"type:varbinary(80);not null;uniqueIndex"`
	UserID       string     `gorm:"type:varbinary(80);index"`
	Action       string     `gorm:"type:varchar(64);index"`
	Resource     string     `gorm:"type:varchar(128);index"`
	At           *time.Time `gorm:"precision:6;index"`
	AtNanosecond uint16     `gorm:"not null"`
}

// TableName selects the table for manager operation audit records.
func (*AuditRow) TableName() string { return "xdts_audit" }

// CredentialRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type CredentialRow struct {
	RowBase
	Kind       string `gorm:"type:varchar(32);not null;index"`
	ResourceID string `gorm:"type:varbinary(80);not null;index"`
	Secret     string `gorm:"type:text;not null"`
}

// TableName selects the table for private node, pipeline and user credentials.
func (*CredentialRow) TableName() string { return "xdts_credential" }

// OutboundMessageRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type OutboundMessageRow struct {
	RowBase
	DispatchToken           string     `gorm:"type:varbinary(80);not null;default:''"`
	DispatchUntil           *time.Time `gorm:"precision:6"`
	DispatchUntilNanosecond uint16     `gorm:"not null;default:0"`
	ResourceID              string     `gorm:"type:varbinary(80);not null;uniqueIndex"`
	AwaitConfig             bool       `gorm:"not null"`
	AcceptedAt              *time.Time `gorm:"precision:6"`
	AcceptedAtNanosecond    uint16     `gorm:"not null;default:0"`
	Route                   string     `gorm:"type:varchar(512);not null"`
	Body                    []byte     `gorm:"type:longblob;not null"`
	NodeID                  string     `gorm:"type:varbinary(80);index"`
	Revision                uint64     `gorm:"not null;index"`
	Kind                    string     `gorm:"type:varchar(32);index"`
}

// TableName selects the table for durable outbound messages and dispatch claims.
func (*OutboundMessageRow) TableName() string { return "xdts_outbox" }

// ReportIDRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type ReportIDRow struct {
	RowBase
	ReportID string `gorm:"type:varbinary(80);not null;uniqueIndex"`
}

// TableName selects the table for processed report identifiers used for deduplication.
func (*ReportIDRow) TableName() string { return "xdts_report_id" }

// ConfigurationRevisionRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type ConfigurationRevisionRow struct {
	RowBase
	Revision   uint64                          `gorm:"not null;index"`
	PipelineID string                          `gorm:"type:varbinary(80);not null;index"`
	Config     *runtimev1alpha1.PipelineConfig `gorm:"serializer:xdts_json;type:json"`
}

// TableName selects the table for immutable pipeline configuration revisions.
func (*ConfigurationRevisionRow) TableName() string { return "xdts_config_revision" }

// appendOnly records that an archived revision is never rewritten under the same
// record key, so row planning does not compare its configuration payload.
func (*ConfigurationRevisionRow) appendOnly() {}

// ManagementActionRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type ManagementActionRow struct {
	RowBase
	ResourceID string          `gorm:"type:varbinary(80);not null;uniqueIndex"`
	Digest     string          `gorm:"type:varbinary(128)"`
	Response   json.RawMessage `gorm:"type:longblob"`
	Status     int             `gorm:"not null"`
}

// TableName selects the table for reserved action identifiers and their saved responses.
func (*ManagementActionRow) TableName() string { return "xdts_action" }

// StatusReportOrderRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type StatusReportOrderRow struct {
	RowBase
	StatusKey        string     `gorm:"type:varbinary(512);not null;uniqueIndex"`
	Epoch            uint64     `gorm:"not null"`
	Generation       uint64     `gorm:"not null"`
	Origin           *time.Time `gorm:"precision:6"`
	OriginNanosecond uint16     `gorm:"not null"`
}

// TableName selects the table for pipeline status ordering fences.
func (*StatusReportOrderRow) TableName() string { return "xdts_status_order" }

// UserSessionRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type UserSessionRow struct {
	RowBase
	TokenHash         string     `gorm:"type:varbinary(64);not null;uniqueIndex"`
	UserID            string     `gorm:"type:varbinary(80);not null;index"`
	Expires           *time.Time `gorm:"precision:6;not null;index"`
	ExpiresNanosecond uint16     `gorm:"not null"`
}

// TableName selects the table for hashed user sessions and their expiry times.
func (*UserSessionRow) TableName() string { return "xdts_session" }

// ManagerMetadataRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type ManagerMetadataRow struct {
	RowBase
	ReportProgress              map[string]statemodel.ReportProgress `gorm:"serializer:xdts_json;type:json"`
	MetricTotalsSince           *time.Time                           `gorm:"precision:6"`
	MetricTotalsSinceNanosecond uint16                               `gorm:"not null"`
	StorageVersion              uint64                               `gorm:"not null"`
	StateSchema                 int                                  `gorm:"not null"`
	Revision                    uint64                               `gorm:"not null"`
}

// TableName selects the table for manager schema, revision and metric tracking metadata.
func (*ManagerMetadataRow) TableName() string { return "xdts_manager_meta" }

// AlarmNotificationRow stores a SQL projection owned by the manager repository.
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=xdts.io/mysql/internal/manager/repository/mysql.Row
type AlarmNotificationRow struct {
	RowBase
	ResourceID              string                               `gorm:"type:varbinary(80);not null;uniqueIndex"`
	Receiver                *apiv1alpha1.NotificationDestination `gorm:"serializer:xdts_json;type:json"`
	Message                 *apiv1alpha1.AlarmNotificationSpec   `gorm:"serializer:xdts_json;type:json"`
	RetryLimit              int                                  `gorm:"not null"`
	Attempts                int                                  `gorm:"not null"`
	Status                  string                               `gorm:"type:varchar(32);not null;index"`
	NextAttemptAt           *time.Time                           `gorm:"precision:6"`
	NextAttemptAtNanosecond uint16                               `gorm:"not null"`
	DispatchToken           string                               `gorm:"type:varbinary(80);not null"`
	DispatchUntil           *time.Time                           `gorm:"precision:6"`
	DispatchUntilNanosecond uint16                               `gorm:"not null"`
	LastError               string                               `gorm:"type:text"`
}

// TableName selects the durable alarm notification outbox table.
func (*AlarmNotificationRow) TableName() string { return "xdts_notification" }

func (r *Repository) rowModels() []any {
	return []any{&NotificationReceiverRow{}, &ScriptRow{}, &AlarmNotificationRow{}, &NodeRow{}, &DataSourceRow{}, &ChannelRow{}, &PipelineRow{}, &MappingRow{}, &AlarmRuleRow{}, &ConsistencyCheckRow{}, &ConsistencyStateRow{}, &ConsistencyResultRow{}, &AccessRoleRow{}, &UserRow{}, &NodeStatusRow{}, &MetricRow{}, &MetricTotalRow{}, &LogRow{}, &AlarmRow{}, &CommandRow{}, &AuditRow{}, &CredentialRow{}, &OutboundMessageRow{}, &ReportIDRow{}, &ConfigurationRevisionRow{}, &ManagementActionRow{}, &StatusReportOrderRow{}, &UserSessionRow{}, &ManagerMetadataRow{}}
}

// appendOnly records that a log entry is never rewritten under the same id.
func (*LogRow) appendOnly() {}

// appendOnly records that an audit record is never rewritten under the same id.
func (*AuditRow) appendOnly() {}

// appendOnly records that a processed report id is never rewritten.
func (*ReportIDRow) appendOnly() {}

// appendOnly records that a metric is keyed by the digest of its content, so the
// same record key always carries the same payload.
func (*MetricRow) appendOnly() {}
