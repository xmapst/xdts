import { alarmDisplay, alarmMonitors, defaultAlarmRule, defaultReceiver, isCycleMonitor, isThresholdMonitor, receiverKinds } from './alarm'
import { text } from './i18n'
import type { AlarmRule, DataMediaPair, Entities, Entity, Resource, Snapshot } from './model'
import { entityList, nodeRelayPolicies } from './model'

export interface Field { path: string; label: string; kind?: 'number' | 'boolean' | 'select' | 'reference' | 'references' | 'node' | 'nodes' | 'list' | 'properties' | 'json' | 'columns' | 'textarea' | 'password'; required?: boolean; options?: string[]; optionLabels?: Readonly<Record<string, string>>; resource?: Resource; min?: number; max?: number; minLength?: number; maxLength?: number; multiline?: boolean; hint?: string; section?: string; unsupported?: boolean; disabledOptions?: string[]; visible?: (entity: Entity) => boolean }
export interface ResourceDefinition { fields: Field[]; columns: string[] }
const description: Field = { path: 'description', label: text.description, kind: 'textarea' }
const name: Field = { path: 'name', label: text.name, required: true }
const enabled: Field = { path: 'enabled', label: text.enabled, kind: 'boolean' }
const reference = (path: string, label: string, resource: Resource, required = true): Field => ({ path, label, resource, required, kind: 'reference' })
const position = (prefix: string): Field[] => [
  { path: `${prefix}.file`, label: text.binlogFile, section: text.position },
  { path: `${prefix}.offset`, label: text.binlogOffset, kind: 'number', min: 0, max: 4294967295, section: text.position },
  { path: `${prefix}.gtid`, label: text.gtid, section: text.position },
]

export const mappingRuleFields: Field[] = [
    { path: 'source_table.schema', label: text.sourceSchema, required: true, hint: text.mediaPatternHint, section: text.sourceMedia },
    { path: 'source_table.name', label: text.sourceTableName, hint: text.sourceTableHint, section: text.sourceMedia },
    { path: 'source_table.key_columns', label: text.keys, kind: 'list', hint: text.keysHint, section: text.sourceMedia },
    { path: 'target_table.schema', label: text.targetSchema, required: true, hint: text.mediaPatternHint, section: text.targetMedia },
    { path: 'target_table.name', label: text.targetTableName, hint: text.targetTableHint, section: text.targetMedia },
    { path: 'target_table.key_columns', label: text.keys, kind: 'list', hint: text.keysHint, section: text.targetMedia },
    { path: 'column_mode', label: text.columnMode, kind: 'select', options: ['INCLUDE', 'EXCLUDE'], section: text.mapping },
    { path: 'columns', label: text.columns, kind: 'columns', hint: text.columnHint, section: text.mapping },
    { ...reference('script_id', text.luaScript, 'scripts', false), hint: text.scriptReferenceHint, section: text.mapping },
    { path: 'pull_weight', label: text.pullWeight, kind: 'number', min: 1, max: 1000, required: true }, { path: 'push_weight', label: text.pushWeight, kind: 'number', min: 1, max: 1000, required: true }, description]

export const definitions: Record<Resource, ResourceDefinition> = {
  consistency_checks: {
    columns: ['name', 'pipeline_id', 'enabled', 'check_status', 'interval_seconds', 'auto_repair'],
    fields: [
      { ...name, maxLength: 128 }, reference('pipeline_id', text.pipeline, 'pipelines'), enabled, description,
      { path: 'interval_seconds', label: text.checkInterval, kind: 'number', min: 60, max: 604800, required: true, section: text.checkScope },
      { path: 'recheck_seconds', label: text.checkRecheck, kind: 'number', min: 1, max: 3600, required: true, section: text.checkScope },
      { path: 'max_rows', label: text.checkRows, kind: 'number', min: 1, max: 1000000, required: true, section: text.checkScope },
      { path: 'include', label: text.checkInclude, kind: 'list', multiline: true, hint: text.checkPatternHint, section: text.checkScope },
      { path: 'exclude', label: text.checkExclude, kind: 'list', multiline: true, section: text.checkScope },
      { path: 'repair_limit', label: text.repairLimit, kind: 'number', min: 1, max: 100000, required: true, section: text.repair },
      { path: 'auto_repair', label: text.checkAutoRepair, kind: 'boolean', section: text.repair },
      { path: 'repair_delete', label: text.checkDelete, kind: 'boolean', section: text.repair },
    ],
  },
  scripts: { columns: ['name', 'timeout_ms', 'description'], fields: [{ ...name, maxLength: 512 }, { path: 'script', label: text.scriptBody, kind: 'textarea', required: true, maxLength: 65536, hint: text.scriptBodyHint }, { path: 'timeout_ms', label: text.scriptTimeout, kind: 'number', min: 0, max: 5000, required: true, hint: text.scriptTimeoutHint }, description] },
  nodes: {
    columns: ['name', 'status', 'enabled', 'last_seen', 'config_revision'],
    fields: [
      name,
      { path: 'advertise', label: text.nodeAdvertise, maxLength: 512, hint: text.nodeAdvertiseHint, section: '网络选项' },
      { path: 'listen', label: text.nodeListen, maxLength: 512, hint: text.nodeListenHint, section: '网络选项' },
      { path: 'relay_policy', label: text.nodeRelayPolicy, kind: 'select', options: [...nodeRelayPolicies], optionLabels: text.nodeRelayOptions, hint: text.nodeRelayPolicyHint, section: '网络选项' },
      { path: 'relays', label: text.nodeRelays, kind: 'nodes', resource: 'nodes', hint: text.nodeRelaysHint, section: '网络选项',
        visible: entity => 'advertise' in entity && !!entity.relay_policy && entity.relay_policy !== 'auto' },
      enabled, description,
    ],
  },
  sources: { columns: ['name', 'node_id', 'host', 'username'], fields: [{ ...name, label: text.sourceName }, { ...reference('node_id', text.ownerNode, 'nodes'), hint: text.sourceOwnerHint },
    { path: 'host', label: text.host, required: true, section: text.connection }, { path: 'port', label: text.port, kind: 'number', min: 1, max: 65535, required: true, section: text.connection },
    { path: 'username', label: text.username, required: true, section: text.connection },
    { path: 'password', label: text.password, kind: 'password', section: text.connection }, { path: 'charset', label: text.charset, kind: 'select', options: ['utf8mb4', 'utf8', 'gbk', 'latin1'], required: true, section: text.connection },
    { path: 'tls', label: text.tls, kind: 'boolean', section: text.connection }, { path: 'properties', label: text.properties, kind: 'properties', hint: text.propertiesHint }, description] },
  channels: { columns: ['name', 'status', 'sync_mode', 'sync_consistency'], fields: [name, { path: 'sync_mode', label: text.syncMode, kind: 'select', options: ['FIELD', 'ROW'] },
    { path: 'sync_consistency', label: text.consistency, kind: 'select', options: ['BASE', 'MEDIA', 'STORE'], hint: text.engineHint },
    { path: 'enable_remedy', label: text.remedy, kind: 'boolean', hint: text.remedyHint }, { path: 'remedy_delay_seconds', label: text.remedyDelay, kind: 'number', min: 1, max: 86400 }, description] },
  pipelines: { columns: ['name', 'channel_id', 'source_id', 'target_id', 'mapping_ids'], fields: [name, { ...reference('channel_id', text.channel, 'channels'), hint: text.pipelineChannelHint }, { ...reference('mapping_ids', text.mappingConfiguration, 'mappings'), kind: 'references', hint: text.mappingSelectHint }, description,
    { ...reference('source_id', text.sourceEndpoint, 'sources'), hint: text.endpointHint, section: text.assignment },
    { ...reference('target_id', text.targetEndpoint, 'sources'), hint: text.endpointHint, section: text.assignment },
    { path: 'parameters.batch_size', label: text.batchSize, kind: 'number', min: 1, max: 100000, required: true, section: text.execution },
    { path: 'parameters.parallelism', label: text.parallelism, kind: 'number', min: 1, max: 128, required: true, section: text.execution },
    { path: 'parameters.poll_interval_ms', label: text.pollInterval, kind: 'number', min: 10, max: 60000, required: true, section: text.execution },
    { path: 'parameters.retry_limit', label: text.retryLimit, kind: 'number', min: 0, max: 100, required: true, section: text.execution },
    { path: 'parameters.conflict_policy', label: text.conflictPolicy, kind: 'select', options: ['UPSERT', 'STRICT', 'ERROR', 'IGNORE', 'OVERWRITE', 'LUA'], hint: '仅 UPSERT 支持全量。覆盖模式会删除主键匹配行并执行 REPLACE，可能影响其他唯一键和外键。Lua 需要冲突钩子。', section: text.execution },
    { path: 'parameters.server_id', label: text.serverID, kind: 'number', min: 1, max: 4294967295, required: true, hint: '新建时自动分配，可按 MySQL 复制拓扑调整。', section: text.execution },
    { path: 'parameters.max_events_per_second', label: '单边限速（事件/秒）', kind: 'number', min: 0, max: 1000000000, section: text.execution, hint: '按完整事务限速，0 表示不限速' },
    { path: 'parameters.max_write_qps', label: '目标端写入 QPS', kind: 'number', min: 0, max: 1000000000, section: text.execution, hint: '限制每条管道的 DML 语句频率，0 表示不限速' },
    { path: 'parameters.full_column_match', label: '允许无主键表全列匹配', kind: 'boolean', section: text.execution, hint: '需要 ROW 和完整行镜像，可能全表扫描。重复行无法区分，全量需选择一致性快照。' },
    { path: 'parameters.fullsync_mode', label: '全量模式', kind: 'select', options: ['segmented_replay', 'consistent_snapshot'], section: text.execution, hint: '一致性快照需要全局读锁权限和 GTID。快照连接丢失后需要重新全量。' },
    { path: 'parameters.pending_max_bytes', label: '增量暂存上限（字节）', kind: 'number', min: 0, max: 1099511627776, section: text.execution, hint: '仅一致性快照使用。0 表示 256 MiB，达到容量上限后暂停。' },
    { path: 'parameters.fullsync_rows_per_second', label: '全量限速（行/秒）', kind: 'number', min: 0, section: text.execution, hint: '0 表示不限速。' },
    { path: 'parameters.load_batch_size', label: text.loadBatchSize, kind: 'number', min: 1, max: 10000, section: text.execution },
    { path: 'parameters.skip_select_exception', label: text.skipSelectException, kind: 'boolean', hint: text.skipHint, section: text.execution },
    { path: 'parameters.skip_load_exception', label: text.skipLoadException, kind: 'boolean', hint: text.skipHint, section: text.execution },
    { path: 'parameters.skip_no_row', label: text.skipNoRow, kind: 'boolean', section: text.execution },
    { path: 'parameters.use_table_transform', label: text.useTableTransform, kind: 'boolean', section: text.execution },
    { path: 'parameters.dry_run', label: text.dryRun, kind: 'boolean', hint: text.dryRunHint, section: text.execution },
    { path: 'parameters.position_epoch', label: text.positionEpoch, kind: 'number', min: 0, unsupported: true, section: text.position },
    { path: 'parameters.home', label: text.home, kind: 'boolean', hint: text.homeHint, section: text.execution },
    { path: 'parameters.sync_ddl', label: text.syncDDL, kind: 'boolean', hint: text.ddlHint, section: text.execution },
    ...position('parameters.start_position')] },
  mappings: { columns: ['name', 'source_table', 'target_table', 'used_by'], fields: [{ ...name, label: text.mappingName, maxLength: 512 }, description] },
  users: { columns: ['username', 'real_name', 'role', 'department', 'enabled'], fields: [{ path: 'username', label: text.username, required: true }, { path: 'password', label: text.password, kind: 'password', minLength: 8, maxLength: 256, hint: text.passwordHint },
    { path: 'role', label: text.role, kind: 'select', options: ['ADMIN', 'OPERATOR', 'VIEWER'] }, { path: 'real_name', label: text.realName }, { path: 'department', label: text.department }, enabled] },
  // 告警规则与通知接收人各有专用的编辑器（AlarmEditors），这里的字段用于列表、详情和字段标签；visible 只让详情隐藏与监控项无关的字段。
  alarm_rules: { columns: ['name', 'pipeline_id', 'monitor_name', 'condition', 'alarm_state', 'enabled', 'auto_recovery'], fields: [{ ...name, maxLength: 128 }, reference('pipeline_id', text.pipeline, 'pipelines'), { path: 'monitor_name', label: text.monitor, kind: 'select', options: [...alarmMonitors], required: true },
    { path: 'threshold', label: text.thresholdSeconds, kind: 'number', visible: entity => isThresholdMonitor((entity as AlarmRule).monitor_name) && !isCycleMonitor((entity as AlarmRule).monitor_name) },
    { path: 'cycle_threshold', label: text.thresholdCycles, kind: 'number', visible: entity => isCycleMonitor((entity as AlarmRule).monitor_name) }, { path: 'match', label: text.alarmMatch, visible: entity => !isThresholdMonitor((entity as AlarmRule).monitor_name) },
    { path: 'interval_seconds', label: text.interval, kind: 'number' }, { path: 'periods', label: text.alarmPeriods }, { path: 'receiver', label: text.alarmReceivers }, enabled, { path: 'auto_recovery', label: text.recovery, kind: 'boolean' },
    { path: 'recovery_threshold', label: text.recoveryThreshold, kind: 'number', visible: entity => (entity as AlarmRule).auto_recovery === true }, { path: 'recovery_limit', label: text.recoveryLimit, kind: 'number', visible: entity => (entity as AlarmRule).auto_recovery === true }, description] },
  notification_receivers: { columns: ['name', 'kind', 'default', 'configured', 'signed'], fields: [{ ...name, maxLength: 63 }, { path: 'kind', label: text.type, kind: 'select', options: [...receiverKinds], required: true }, { path: 'url', label: text.receiverURL, kind: 'password' }, { path: 'secret', label: text.receiverSecret, kind: 'password' },
    { path: 'default', label: text.receiverDefault, kind: 'boolean' }, { path: 'configured', label: text.credentialsConfigured, kind: 'boolean' }, { path: 'signed', label: text.signingConfigured, kind: 'boolean' }, description] },
}

export function defaultMappingRule(): DataMediaPair {
  return { id: '', source_table: { schema: '', name: '*', key_columns: [] }, target_table: { schema: '', name: '*', key_columns: [] }, column_mode: 'INCLUDE', columns: [], pull_weight: 5, push_weight: 5, description: '' }
}

const defaults = {
  consistency_checks: { id: '', name: '', pipeline_id: '', description: '', enabled: false, interval_seconds: 3600, recheck_seconds: 30, max_rows: 100000, include: [], exclude: [], consistency_mode: 'EVENTUAL', auto_repair: false, repair_delete: false, repair_limit: 1000 },
  scripts: { id: '', name: '', description: '', script: 'function process(row)\n  return true\nend\n', timeout_ms: 100 },
  nodes: { id: '', name: '', description: '', enabled: true, advertise: '', listen: ':2088', relay_policy: 'auto', relays: [], status: '', last_seen: '', config_revision: 0 },
  sources: { id: '', node_id: '', name: '', host: '', port: 3306, username: '', password: '', charset: 'utf8mb4', tls: false, description: '', properties: {} },
  channels: { id: '', name: '', description: '', status: 'STOP', sync_mode: 'FIELD', sync_consistency: 'BASE', enable_remedy: false, remedy_delay_seconds: 60 },
  pipelines: { id: '', name: '', channel_id: '', source_id: '', target_id: '', mapping_ids: [], description: '', select_nodes: [], extract_nodes: [], load_nodes: [], parameters: { full_column_match: false, max_write_qps: 0, max_events_per_second: 0, fullsync_mode: 'segmented_replay', pending_max_bytes: 0, fullsync_rows_per_second: 0, skip_select_exception: false, skip_load_exception: false, skip_ddl_exception: false, skip_no_row: false, use_table_transform: false, load_batch_size: 50, position_epoch: 0, dry_run: false, home: false, selector_mode: 'BINLOG', batch_size: 1000, parallelism: 1, poll_interval_ms: 1000, retry_limit: 3, sync_ddl: false, conflict_policy: 'UPSERT', server_id: 0, start_position: { file: '', offset: 4, gtid: '' } } },
  mappings: { ...defaultMappingRule(), name: '' },
  users: { id: '', username: '', password: '', role: 'VIEWER', real_name: '', department: '', enabled: true },
  alarm_rules: defaultAlarmRule(),
  notification_receivers: defaultReceiver(),
} satisfies Entities

export function defaultEntity(resource: Resource): Entity {
  return structuredClone(defaults[resource])
}

export function normalizePairTables(pair: DataMediaPair): DataMediaPair {
  return { ...pair, source_table: { ...pair.source_table, name: pair.source_table.name || '*' }, target_table: { ...pair.target_table, name: pair.target_table.name || '*' } }
}

export function suggestResourceName(label: string, names: readonly string[], maxBytes = 512): string {
  if (!label) return ''
  const reserved = new Set(names.map((name) => name.trim().toLowerCase()))
  const bytes = new TextEncoder().encode(label)
  const decoder = new TextDecoder('utf-8', { ignoreBOM: true })
  for (let candidate = 1; ; candidate++) {
    const suffix = candidate === 1 ? '' : ` (${candidate})`
    let limit = Math.min(bytes.length, maxBytes - suffix.length)
    while (limit < bytes.length && ((bytes[limit] ?? 0) & 0xc0) === 0x80) limit--
    const name = decoder.decode(bytes.subarray(0, limit)).trimEnd() + suffix
    if (!reserved.has(name.toLowerCase())) return name
  }
}

export function exactMediaName(name: string): boolean {
  // 服务端将含正则运算符（包括 $）的名称按模式处理。
  return /^[A-Za-z_][A-Za-z0-9_]{0,127}$/.test(name)
}

export function isSingleTablePair(pair: DataMediaPair): boolean {
  return exactMediaName(pair.source_table.schema) && exactMediaName(pair.source_table.name)
}

export function mappingNames(pair: DataMediaPair) {
  const sourceSchema = pair.source_table.schema || text.sourceSchema
  const sourceTable = pair.source_table.name || '*'
  const targetSchema = previewMediaName(sourceSchema, pair.target_table.schema, text.targetSchema)
  const targetTable = previewMediaName(sourceTable, pair.target_table.name, '*')
  return { sourceLabel: `${sourceSchema}.${sourceTable}`, targetLabel: `${targetSchema}.${targetTable}` }
}

function previewMediaName(source: string, target: string, placeholder: string): string {
  if (/^[A-Za-z_][A-Za-z0-9_$]*\[[0-9]+-[0-9]+\][A-Za-z0-9_$]*$/.test(target)) return target
  if (!target || /[*?+|(){}[\]\\$^.]/.test(target)) return source || placeholder
  return target
}

export function singleTableEntity(base: DataMediaPair): DataMediaPair {
  const pair = defaultMappingRule()
  return { ...pair,
    source_table: { ...pair.source_table, schema: exactMediaName(base.source_table.schema) ? base.source_table.schema : '', name: '' },
    target_table: { ...pair.target_table, schema: base.target_table.schema } }
}

export function pathValue(value: unknown, path: string): unknown {
  return path.split('.').reduce<unknown>((current, part) => current && typeof current === 'object' && part in current ? Reflect.get(current, part) : undefined, value)
}
export function setPath<T extends object>(value: T, path: string, update: unknown): T {
  const clone = structuredClone(value)
  const parts = path.split('.')
  let target: object = clone
  for (const part of parts.slice(0, -1)) {
    const next: unknown = Reflect.get(target, part)
    if (!next || typeof next !== 'object') Reflect.set(target, part, {})
    target = Reflect.get(target, part) as object
  }
  Reflect.set(target, parts.at(-1)!, update)
  return clone
}

export function fieldLabel(resource: Resource, path: string): string {
  const special: Record<string, string> = { check_status: text.checkStatus, source_table: text.mappingSource, target_table: text.mappingTarget, used_by: text.mappingUsage, status: text.status, last_seen: text.lastSeen, config_revision: text.version, configured: text.credentialsConfigured, signed: text.signingConfigured, condition: text.alarmCondition, alarm_state: text.status }
  return definitions[resource].fields.find(field => field.path === path)?.label ?? special[path] ?? path
}
export function referenceLabel(snapshot: Snapshot, resource: Resource, id: string): string {
  const list = entityList(snapshot, resource)
  const entity = list.find(item => item.id === id)
  if (!entity) return id || '—'
  if (resource === 'users' && 'username' in entity) return entity.username
  if ('name' in entity) {
    if (resource === 'sources' && 'node_id' in entity && entity.node_id) return `${entity.name} · ${referenceLabel(snapshot, 'nodes', entity.node_id)}`
    return entity.name
  }
  return id
}

export function displayValue(snapshot: Snapshot, resource: Resource, entity: Entity, path: string): string {
  if (resource === 'users' && path === 'role' && 'role' in entity) return snapshot.roles.find(item => item.id === entity.role)?.name ?? text.options[entity.role] ?? entity.role
  const alarm = alarmDisplay(snapshot, resource, entity, path)
  if (alarm !== undefined) return alarm
  if (resource === 'mappings' && 'source_table' in entity) {
    if (path === 'source_table') return mappingNames(entity).sourceLabel
    if (path === 'target_table') return mappingNames(entity).targetLabel
    if (path === 'used_by') return snapshot.pipelines.filter(pipeline => pipeline.mapping_ids.includes(entity.id)).map(pipeline => pipeline.name).join('、') || text.unboundMapping
  }
  const value = resource === 'nodes' && path === 'relay_policy' && 'advertise' in entity ? entity.relay_policy || 'auto' : pathValue(entity, path)
  const field = definitions[resource].fields.find(item => item.path === path)
  if (field?.resource) {
    return Array.isArray(value) ? value.map(id => referenceLabel(snapshot, field.resource!, String(id))).join('、') || '—' : referenceLabel(snapshot, field.resource, String(value ?? ''))
  }
  if (typeof value === 'boolean') return value ? text.enabled : text.disabled
  if (Array.isArray(value)) return value.join('、') || '—'
  if (value === undefined || value === null || value === '') return '—'
  return field?.optionLabels?.[String(value)] ?? text.options[String(value)] ?? text.states[String(value)] ?? String(value)
}

export interface PropertyEntry { key: string; value: string }

export function parseProperties(entries: PropertyEntry[]): Record<string, string> {
  const keys = new Set<string>()
  return Object.fromEntries(entries.map(entry => {
    const key = entry.key.trim()
    if (!key) throw new Error(text.invalidProperty)
    if (keys.has(key)) throw new Error(text.duplicateProperty)
    keys.add(key)
    return [key, entry.value]
  }))
}

export function validateDraft(resource: Resource, entity: Entity, creating: boolean): string {
  if (resource === 'nodes' && 'advertise' in entity) {
    if (entity.advertise) {
      try {
        const endpoint = new URL(entity.advertise)
        if (endpoint.protocol !== 'tls:' || !endpoint.hostname || !endpoint.port || +endpoint.port < 1 || +endpoint.port > 65535 || endpoint.username || endpoint.password || endpoint.pathname || endpoint.search || endpoint.hash || endpoint.hostname.includes('*')) return text.nodeAddressInvalid
      } catch { return text.nodeAddressInvalid }
    }
    const port = /^(?:\[[^\]]+\]|[^:]*):([0-9]+)$/.exec(entity.listen)?.[1]
    if (entity.listen && (!port || +port < 1 || +port > 65535)) return text.nodeListenInvalid
    const policy = entity.relay_policy || 'auto'
    if (!nodeRelayPolicies.includes(policy)) return text.nodeRelayPolicyInvalid
    if (policy !== 'auto' && !entity.relays?.length) return text.nodeRelaysRequired
  }
  if (resource === 'mappings' && 'source_table' in entity) {
    if (!entity.name.trim()) return `${text.mappingName}：${text.required}`
    const error = validateMappingRule(entity)
    if (error) return error
  }
  if (resource === 'pipelines' && 'mapping_ids' in entity && (entity.mapping_ids.length > 500 || new Set(entity.mapping_ids).size !== entity.mapping_ids.length)) return text.mappingRuleLimit
  for (const field of definitions[resource].fields) {
    const value = pathValue(entity, field.path)
    if (field.required && (value === undefined || value === null || value === '' || (Array.isArray(value) && value.length === 0))) return `${field.label}：${text.required}`
    if (field.kind === 'node' && (!Array.isArray(value) || value.length !== 1)) return `${field.label}：${text.singleNodeRequired}`
    if (field.kind === 'number' && value == null && !field.required) continue
    if (field.kind === 'number' && (typeof value !== 'number' || !Number.isFinite(value) || !Number.isInteger(value) && field.path !== 'threshold' || field.min !== undefined && value < field.min || field.max !== undefined && value > field.max)) return `${field.label}：${text.invalidNumber}`
    if (creating && field.kind === 'password' && resource === 'users' && !value) return `${field.label}：${text.required}`
  }
  return ''
}

export function validateMappingRule(pair: DataMediaPair): string {
  for (const field of mappingRuleFields) {
    const value = pathValue(pair, field.path)
    if (['source_table.schema', 'target_table.schema'].includes(field.path) && (typeof value !== 'string' || !value.trim())) return `${field.label}：${text.required}`
    if (field.required && (value === undefined || value === null || value === '')) return `${field.label}：${text.required}`
    if (field.kind === 'number' && (typeof value !== 'number' || !Number.isFinite(value) || !Number.isInteger(value) || field.min !== undefined && value < field.min || field.max !== undefined && value > field.max)) return `${field.label}：${text.invalidNumber}`
  }
  const targets = new Map<string, string>()
  for (const column of pair.columns ?? []) {
    if (!exactMediaName(column.source_table) || !exactMediaName(column.target_table)) return text.columnTableRequired
    const key = column.source_table.toLocaleLowerCase(), target = column.target_table.toLocaleLowerCase()
    if (targets.has(key) && targets.get(key) !== target) return text.columnTableConflict
    targets.set(key, target)
    if (!column.source.trim() || pair.column_mode !== 'EXCLUDE' && !column.target.trim()) return text.columnNamesRequired
  }
  return ''
}
