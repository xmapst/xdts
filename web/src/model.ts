import type { ConsistencyCheck, ConsistencyResult, ConsistencyState } from './consistency'
import { byID, byTime, compareMetric, compareStatus, compareTime } from './ordering'

export type Role = string
export type Access = 'read' | 'write'
export interface AccessRole { id: string; name: string; description: string; permissions: Partial<Record<Page, Access>> }
export interface SystemInfo { os: string; architecture: string; version: string; cpus: number; goroutines: number; uptime_seconds: number; workers: number; heap_alloc: number; heap_sys: number; capabilities?: string[] }
export const nodeRelayPolicies = ['auto', 'prefer', 'required'] as const
export type NodeRelayPolicy = typeof nodeRelayPolicies[number]
export interface Node { system?: SystemInfo; id: string; name: string; description: string; enabled: boolean; advertise: string; listen: string; relay_policy?: NodeRelayPolicy; relays?: string[]; status: string; last_seen: string; config_revision: number }
export interface DataSource { id: string; node_id: string; name: string; host: string; port: number; database?: string; username: string; password?: string; charset: string; tls: boolean; properties?: Record<string, string>; description: string }
export interface TableConfig { schema: string; name: string; key_columns: string[] }
export interface ColumnPair { source_table: string; target_table: string; source: string; target: string; match_mode?: 'EXACT' | 'REGEX' }
export interface DataMediaPair { script_id?: string; id: string; source_table: TableConfig; target_table: TableConfig; column_mode: 'INCLUDE' | 'EXCLUDE'; columns: ColumnPair[]; pull_weight: number; push_weight: number; description: string }
export interface Mapping extends DataMediaPair { name: string }
export interface Script { id: string; name: string; description: string; script: string; timeout_ms: number }
export type ChannelState = 'START' | 'PAUSE' | 'STOP'
export interface Channel { id: string; name: string; description: string; status: ChannelState; sync_mode: 'FIELD' | 'ROW'; sync_consistency: 'BASE' | 'MEDIA' | 'STORE'; enable_remedy: boolean; remedy_delay_seconds?: number }
export interface Position { file: string; offset: number; gtid?: string }
export interface PipelineParameters { full_column_match?: boolean; max_write_qps?: number; max_events_per_second?: number; fullsync_mode?: string; pending_max_bytes?: number; fullsync_rows_per_second?: number; skip_select_exception?: boolean; skip_load_exception?: boolean; skip_ddl_exception?: boolean; skip_no_row?: boolean; use_table_transform?: boolean; load_batch_size?: number; position_epoch?: number; dry_run?: boolean; home?: boolean; selector_mode: 'BINLOG'; batch_size: number; parallelism: number; poll_interval_ms: number; retry_limit: number; sync_ddl: boolean; conflict_policy: 'UPSERT' | 'STRICT' | 'ERROR' | 'IGNORE' | 'OVERWRITE' | 'LUA'; server_id: number; start_position: Position }
export interface Pipeline { id: string; channel_id: string; source_id?: string; target_id?: string; checkpoint_initialized?: boolean; mapping_ids: string[]; name: string; description: string; select_nodes: string[]; extract_nodes: string[]; load_nodes: string[]; parameters: PipelineParameters }
export interface User { id: string; username: string; password?: string; role: Role; real_name: string; department: string; enabled: boolean }
export interface NodeStatus { position_at?: string; node_id: string; pipeline_id: string; stage: string; status: string; message: string; position: Position; at: string; epoch?: number; generation?: number; leadership?: string; config_revision?: Revision; applied_config_revision?: Revision; desired_config_revision?: Revision; blocking_batch_id?: string }
export interface TableMetric { pair_id: string; namespace: string; table: string; inserted: number; updated: number; deleted: number; rows: number; bytes: number }
export interface Metric {
  has_queue_delay?: boolean
  has_apply_delay?: boolean
  has_position_gap?: boolean
  queue_delay_ms?: number
  apply_delay_ms?: number
  position_gap?: number
  loop_filtered?: number
  skipped?: number; stage?: string; tables?: TableMetric[]; node_id: string; pipeline_id: string; selected: number; extracted: number; transformed: number; loaded: number; failed: number; bytes: number; delay_ms: number; select_ms: number; extract_ms: number; transform_ms: number; load_ms: number; at: string }
export type MetricPoint = Pick<Metric, 'node_id' | 'pipeline_id' | 'stage' | 'at' | 'loaded'>
export interface LogRecord { id: string; node_id: string; pipeline_id: string; level: string; message: string; fields?: Record<string, string>; at: string }
export type CommandAction = 'read-position' | 'key-tables' | 'key-columns' | 'test-source' | 'full-sync' | 'cancel-full-sync' | 'sync-keys' | 'delete-keys' | 'reset-position' | 'delete-position' | 'restart' | 'list-databases' | 'list-tables' | 'list-columns'
export interface MetadataResult { schemas?: string[]; tables?: { schema: string; name: string }[]; columns?: { name: string; data_kind: string; nullable: boolean; primary_key: boolean }[] }
export type FullSyncCompletion = 'KEEP_PAUSED' | 'START_INCREMENTAL'
export interface FullSyncProgress { attempt?: number; stage: string; tables: number; scanned_rows: number; loaded_rows: number; total_batches: number; completed_batches: number; estimated_rows?: number; replay_goal?: string; replay_read?: Position; replay_applied?: Position; blocking_batch_id?: string }
export interface KeyTuple { values: string[] }
// 按主键订正的两个命令：sync-keys 从源库读行写入目标，delete-keys 从目标删行。
export const keyActions: readonly CommandAction[] = ['sync-keys', 'delete-keys']
// holdsPipeline 判断命令运行期间管道是否归它所有：全量同步和按主键订正都是，期间不能改配置、重启或启动通道。
export const holdsPipeline = (action: CommandAction) => action === 'full-sync' || keyActions.includes(action)
export interface Command { schema?: string; table?: string; key_columns?: string[]; keys?: KeyTuple[]; metadata?: MetadataResult; full_sync?: FullSyncProgress; full_sync_completion?: FullSyncCompletion; id: string; node_id: string; pipeline_id: string; source_id: string; action: CommandAction; position: Position; status: string; message: string; at: string; completed_at: string }
export interface CommandInput { schema?: string; table?: string; key_columns?: string[]; keys?: KeyTuple[]; full_sync_completion?: FullSyncCompletion; action: CommandAction; pipeline_id: string; source_id: string; position?: Position }
export interface AuditRecord { id: string; user_id: string; action: string; resource: string; at: string }
// 告警规则、通知接收人与告警事件的 JSON 是 proto JSON：零值可能省略，所以可为零值的字段都是可选的。
export interface AlarmRule { id: string; pipeline_id: string; name: string; monitor_name: string; threshold?: number; interval_seconds?: number; enabled?: boolean; receiver?: string; auto_recovery?: boolean; description?: string; match?: string; periods?: string; recovery_threshold?: number; recovery_limit?: number }
// url 与 secret 只写不读：快照里它们永远为空，configured 与 signed 表示是否已配置。
export interface NotificationReceiver { id: string; name: string; kind: string; url?: string; secret?: string; description?: string; default?: boolean; configured?: boolean; signed?: boolean }
export interface AlarmEvent { id: string; rule_id: string; pipeline_id: string; message?: string; value?: number; recovered?: boolean; at: string }
export interface Entities { consistency_checks: ConsistencyCheck; nodes: Node; sources: DataSource; channels: Channel; pipelines: Pipeline; mappings: Mapping; users: User; scripts: Script; alarm_rules: AlarmRule; notification_receivers: NotificationReceiver }
export type Resource = keyof Entities
export type Entity = Entities[Resource]
export type Page = Resource | 'roles' | 'fullsync' | 'topology' | 'transport' | 'overview' | 'metrics' | 'logs' | 'positions' | 'commands' | 'audit' | 'alarms'
export type Revision = string | number
export interface Snapshot { roles: AccessRole[]; consistency_checks: ConsistencyCheck[]; consistency_states: ConsistencyState[]; consistency_results: ConsistencyResult[]; revision: Revision; nodes: Node[]; sources: DataSource[]; channels: Channel[]; pipelines: Pipeline[]; mappings: Mapping[]; users: User[]; scripts: Script[]; alarm_rules: AlarmRule[]; notification_receivers: NotificationReceiver[]; alarms: AlarmEvent[]; statuses: NodeStatus[]; metrics: Metric[]; logs: LogRecord[]; commands: Command[]; audit: AuditRecord[] }

export const emptySnapshot: Snapshot = { roles: [], consistency_checks: [], consistency_states: [], consistency_results: [], revision: 0, nodes: [], sources: [], channels: [], pipelines: [], mappings: [], users: [], scripts: [], alarm_rules: [], notification_receivers: [], alarms: [], statuses: [], metrics: [], logs: [], commands: [], audit: [] }

export function normalizeSnapshot(value: Partial<Snapshot>, base = emptySnapshot): Snapshot {
  const result = { ...base, ...value }
  function sort<K extends Exclude<keyof Snapshot, 'revision'>>(key: K, order: (rows: Snapshot[K]) => Snapshot[K]) {
    if (Object.hasOwn(value, key)) result[key] = value[key] == null ? emptySnapshot[key] : order(value[key])
  }
  sort('consistency_checks', byID)
  sort('consistency_results', rows => rows.toSorted((a, b) => compareTime(b.finished_at, a.finished_at)))
  sort('roles', byID)
  sort('scripts', byID)
  sort('nodes', byID)
  sort('sources', byID)
  sort('channels', byID)
  sort('pipelines', byID)
  sort('mappings', byID)
  sort('users', byID)
  sort('alarm_rules', byID)
  sort('notification_receivers', byID)
  sort('alarms', byTime)
  sort('statuses', rows => rows.toSorted(compareStatus))
  sort('metrics', rows => rows.toSorted(compareMetric))
  sort('logs', byTime)
  sort('commands', byTime)
  sort('audit', byTime)
  result.consistency_states ??= emptySnapshot.consistency_states
  return result
}

export function entityList(snapshot: Snapshot, resource: Resource): Entity[] {
  return snapshot[resource]
}

export function canWrite(user: User | null, resource: Page, roles: AccessRole[] = []): boolean {
  if (!user || user.role === 'VIEWER') return false
  if (user.role === 'ADMIN') return true
  if (resource === 'users' || resource === 'roles' || resource === 'nodes' || resource === 'transport') return false
  if (user.role === 'OPERATOR') return resource !== 'notification_receivers'
  return roles.find(role => role.id === user.role)?.permissions[resource] === 'write'
}

export function commandFeature(action: CommandAction): Page {
  if (action === 'restart') return 'commands'
  if (action.endsWith('full-sync')) return 'fullsync'
  if (action.endsWith('position')) return 'positions'
  if (action.endsWith('keys') || action.startsWith('key-')) return 'consistency_checks'
  return 'sources'
}

// resourcePath 返回资源在接口路径里的名字：资源键沿用快照里的下划线写法，接口路径用连字符（alarm_rules → alarm-rules）。
export function resourcePath(resource: Resource): string {
  return resource.replaceAll('_', '-')
}

