import { useEffect, useId, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { errorMessage } from '../api'
import { text, pageTitle } from '../i18n'
import type { ColumnPair, Entity, Resource, Snapshot } from '../model'
import { canWrite, entityList } from '../model'
import { accessible } from '../navigation'
import { defaultEntity, definitions, parseProperties, pathValue, referenceLabel, setPath, suggestResourceName, validateDraft } from '../schema'
import type { Field } from '../schema'
import { useConsole } from '../store'
import {
  interpretationEditingBlocked,
  pipelineEndpointsEditable,
  pipelineEndpointSources,
  sourceIdentityEditingLocked,
  sourceOwnerNode,
} from '../selectors'
import { CancelEdit, Modal } from './UI'
import { LuaScriptHelp } from './LuaScriptHelp'
import { LazyLuaEditor } from './LazyLuaEditor'
import { PropertyEditor } from './PropertyEditor'
import { ColumnMappingEditor } from './ColumnMappingEditor'
import { MappingEditor } from './MappingEditor'
import { PipelineMappingSelector } from './PipelineMappingSelector'
import { AlarmRuleEditor, ReceiverEditor } from './AlarmEditors'
import { Plus } from 'lucide-react'
import '../styles/setup.css'

interface EditorProps {
  onSaved?: (saved: Entity) => void
  resource: Resource
  entity: Entity
  creating: boolean
  onClose: () => void
}

function creationDraft(resource: Resource, entity: Entity, snapshot: Snapshot): Entity {
  if (resource === 'sources' && 'host' in entity && !entity.node_id) {
    const [owner, anotherOwner] = snapshot.nodes.filter((node) => node.enabled)
    if (owner && !anotherOwner) return { ...entity, node_id: owner.id }
  }
  if (resource === 'pipelines' && 'parameters' in entity) {
    let serverID = entity.parameters.server_id
    if (!serverID) {
      const ids = new Set(snapshot.pipelines.map((pipeline) => pipeline.parameters.server_id))
      do {
        serverID = crypto.getRandomValues(new Uint32Array(1))[0] ?? 0
      } while (!serverID || ids.has(serverID))
    }
    const [channel, anotherChannel] = snapshot.channels.filter((channel) => channel.status === 'STOP')
    const requested = snapshot.channels.find((channel) => channel.id === entity.channel_id)
    return {
      ...entity,
      channel_id: requested && requested.status !== 'START' ? requested.id : (channel && !anotherChannel ? channel.id : ''),
      parameters: { ...entity.parameters, server_id: serverID },
    }
  }
  return entity
}

function sourceNameSuggestion(entity: Entity, snapshot: Snapshot): string {
  if (!('host' in entity) || !entity.host.trim()) return ''
  const host = entity.host.trim()
  const endpoint = host.includes(':') && !host.startsWith('[') ? `[${host}]` : host
  const label = entity.port && entity.port !== 3306 ? `${endpoint}:${entity.port}` : host
  return suggestResourceName(label, snapshot.sources.map((source) => source.name))
}

export function EntityEditor(props: EditorProps) {
  if (props.resource === 'alarm_rules' && 'monitor_name' in props.entity)
    return <AlarmRuleEditor rule={props.entity} creating={props.creating} onClose={props.onClose} />
  if (props.resource === 'notification_receivers' && 'kind' in props.entity)
    return <ReceiverEditor receiver={props.entity} creating={props.creating} onClose={props.onClose} />
  return props.resource === 'mappings' && 'source_table' in props.entity ? (
    <MappingEditor mapping={props.entity} creating={props.creating} onClose={props.onClose} onSaved={props.onSaved} />
  ) : (
    <ResourceEditor {...props} />
  )
}

function ResourceEditor({ resource, entity, creating, onClose, onSaved }: EditorProps) {
  const [draft, setDraft] = useState(() => {
    const initial = 'advertise' in entity ? {
      ...entity,
      advertise: /\.xdts\.invalid:\d+$/.test(entity.advertise) ? '' : entity.advertise,
      relay_policy: entity.relay_policy || 'auto',
    } : entity
    return creating ? creationDraft(resource, initial, useConsole.getState().snapshot) : initial
  })
  const [review, setReview] = useState<{ result: Entity; title: string; summary: string; warning: string }>()
  const [error, setError] = useState('')
  const [dependency, setDependency] = useState<{
    resource: 'sources' | 'channels' | 'mappings'
    field: 'source_id' | 'target_id' | 'channel_id' | 'mapping_ids'
  }>()
  const errorBox = useRef<HTMLDivElement>(null)
  const fieldPrefix = useId()
  const advancedSettings = useRef<HTMLDetailsElement>(null)
  useEffect(() => {
    if (error) errorBox.current?.scrollIntoView?.({ block: 'nearest' })
  }, [error])
  const [revision] = useState(() => useConsole.getState().snapshot.revision)
  const [jsonInputs, setJSONInputs] = useState<Record<string, string>>(() =>
    Object.fromEntries(
      definitions[resource].fields
        .filter((field) => field.kind === 'json')
        .map((field) => [field.path, JSON.stringify(pathValue(entity, field.path) ?? {}, null, 2)]),
    ),
  )
  const [listInputs, setListInputs] = useState<Record<string, string>>(() =>
    Object.fromEntries(
      definitions[resource].fields
        .filter((field) => field.kind === 'list')
        .map((field) => {
          const value = pathValue(entity, field.path)
          return [field.path, Array.isArray(value) ? value.join(field.multiline ? '\n' : ', ') : '']
        }),
    ),
  )
  const [properties, setProperties] = useState(() => {
    const value = pathValue(entity, 'properties')
    return value && typeof value === 'object'
      ? Object.entries(value).map(([key, item]) => ({ key, value: String(item) }))
      : []
  })
  const [original] = useState({ draft, jsonInputs, listInputs, properties })
  const dirty =
    original.draft !== draft ||
    original.jsonInputs !== jsonInputs ||
    original.listInputs !== listInputs ||
    original.properties !== properties
  const busy = useConsole((state) => state.busy)
  const snapshot = useConsole((state) => state.snapshot)
  const user = useConsole((state) => state.user)
  const refresh = useConsole((state) => state.refresh)
  const navigate = useConsole((state) => state.navigate)
  const pipeline = resource === 'pipelines' && 'parameters' in draft ? draft : undefined
  const source = snapshot.sources.find((source) => source.id === pipeline?.source_id)
  const target = snapshot.sources.find((source) => source.id === pipeline?.target_id)
  const newPipeline = creating && !!pipeline
  const automaticName = creating && (resource === 'sources' || !!pipeline)
  const defaultName = !automaticName ? '' : pipeline
    ? suggestResourceName(source && target ? `${source.name} → ${target.name}` : '', snapshot.pipelines.map((item) => item.name))
    : sourceNameSuggestion(draft, snapshot)
  const mutate = useConsole((state) => state.mutate)
  const editingBlocked = !creating && resource === 'sources' && interpretationEditingBlocked(snapshot, entity.id)
  const sourceIdentityLocked = !creating && resource === 'sources' && sourceIdentityEditingLocked(snapshot, entity.id)
  const update = (path: string, value: unknown) =>
    setDraft((current) => {
      const next = setPath(current, path, value)
      if (path === 'auto_repair' && !value) return setPath(next, 'repair_delete', false)
      return next
    })

  async function submit(event: FormEvent) {
    event.preventDefault()
    let result = draft
    for (const [path, value] of Object.entries(listInputs)) {
      const multiline = definitions[resource].fields.find((field) => field.path === path)?.multiline
      result = setPath(
        result,
        path,
        value
          .split(multiline ? /[,\r\n]/ : ',')
          .map((item) => item.trim())
          .filter(Boolean),
      )
    }
    try {
      for (const [path, input] of Object.entries(jsonInputs)) {
        const value: unknown = JSON.parse(input)
        if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error(text.invalidJSON)
        result = setPath(result, path, value)
      }
    } catch {
      setError(text.invalidJSON)
      return
    }
    try {
      if (resource === 'sources') result = setPath(result, 'properties', parseProperties(properties))
    } catch (error) {
      if (advancedSettings.current) advancedSettings.current.open = true
      setError(errorMessage(error))
      return
    }
    if (automaticName && 'name' in result && !result.name.trim()) result = { ...result, name: defaultName }
    if (resource === 'channels' && !creating) {
      result = { ...result }
      Reflect.deleteProperty(result, 'status')
    }
    if (resource === 'nodes' && 'advertise' in result) {
      if (result.advertise && !result.advertise.includes('://')) {
        const address = result.advertise.trim()
        result = {
          ...result,
          advertise: 'tls://' + address + (address.includes(':') && !address.endsWith(']') ? '' : ':2088'),
        }
      }
      result = { ...result, relays: result.relay_policy === 'auto' ? [] : result.relays }
      for (const field of ['status', 'last_seen', 'config_revision', 'system']) Reflect.deleteProperty(result, field)
    }
    if (resource === 'pipelines' && 'parameters' in result) {
      const channelID = result.channel_id
      if (newPipeline && snapshot.channels.some((channel) => channel.id === channelID && channel.status === 'START')) {
        setError('所选通道正在同步。请选已停止或暂停的通道，再保存管道。')
        return
      }
      const sourceID = result.source_id,
        targetID = result.target_id
      if (
        (creating || sourceID !== pathValue(entity, 'source_id') || targetID !== pathValue(entity, 'target_id')) &&
        (!sourceOwnerNode(
          snapshot,
          snapshot.sources.find((source) => source.id === sourceID),
        ) ||
          !sourceOwnerNode(
            snapshot,
            snapshot.sources.find((source) => source.id === targetID),
          ))
      ) {
        setError(text.ownershipMissing)
        return
      }
      result = { ...result, parameters: { ...result.parameters } }
      for (const field of ['select_nodes', 'extract_nodes', 'load_nodes']) Reflect.deleteProperty(result, field)
      Reflect.deleteProperty(result.parameters, 'canal_id')
    }
    const validation = validateDraft(resource, result, creating)
    if (validation) {
      if (
        [text.nodeAddressInvalid, text.nodeListenInvalid, text.nodeRelayPolicyInvalid, text.nodeRelaysRequired].includes(validation) &&
        advancedSettings.current
      ) {
        advancedSettings.current.open = true
      }
      setError(validation)
      return
    }
    setError('')
    if (resource === 'consistency_checks' && 'auto_repair' in result && result.auto_repair) {
      const scope = result.include?.join('、') || '全部目标表'
      const exclude = result.exclude?.length ? '，排除 ' + result.exclude.join('、') : ''
      const action = result.repair_delete ? '。将删除仅目标端存在的行，删除后无法撤销。' : '。保留仅目标端存在的行。'
      setReview({
        result,
        title: '确认启用自动修复',
        summary: referenceLabel(snapshot, 'pipelines', result.pipeline_id) + ' · ' + scope + exclude,
        warning: `将按主键写入目标库，每表每次最多修复 ${result.repair_limit} 个主键${action}`,
      })
      return
    }
    if (
      resource === 'users' &&
      'role' in entity &&
      'role' in result &&
      (entity.role !== result.role || (creating && result.role !== 'VIEWER'))
    ) {
      const roleName = (id: string) => snapshot.roles.find((r) => r.id === id)?.name ?? text.options[id] ?? id
      const from = creating ? '' : roleName(entity.role) + ' → '
      setReview({
        result,
        title: '确认分配角色',
        summary: result.username + ' · ' + from + roleName(result.role),
        warning: creating ? '账号创建后将获得该角色的全部权限。' : '调整后，原会话会失效，该用户需要重新登录。',
      })
      return
    }
    await save(result)
  }
  async function save(result: Entity) {
    if (busy) return
    const saved = await mutate(resource, result, creating, newPipeline ? snapshot.revision : revision)
    if (saved) {
      onSaved?.(saved)
      onClose()
    } else {
      const failure = useConsole.getState().error
      if (newPipeline && failure === text.revisionConflict) {
        await refresh(false, true)
        setError('配置已更新。请核对通道状态与同步范围，再保存。')
      } else setError(failure)
    }
  }

  function dependencyAction(field: Field) {
    if (!newPipeline || !field.resource || !user || !accessible(field.resource, user.role, snapshot.roles) || !canWrite(user, field.resource, snapshot.roles)) return null
    if ((field.path === 'source_id' || field.path === 'target_id') && snapshot.nodes.some((node) => node.enabled)) {
      const path = field.path
      return <button type="button" className="text-link small" disabled={busy} onClick={() => setDependency({ resource: 'sources', field: path })}><Plus size={14} />{path === 'source_id' ? '新建源数据源' : '新建目标数据源'}</button>
    }
    if (field.path === 'channel_id') {
      return <button type="button" className="text-link small" disabled={busy} onClick={() => setDependency({ resource: 'channels', field: 'channel_id' })}><Plus size={14} />新建通道</button>
    }
    if (field.path === 'mapping_ids') {
      return <button type="button" className="text-link small" disabled={busy} onClick={() => setDependency({ resource: 'mappings', field: 'mapping_ids' })}><Plus size={14} />新建映射</button>
    }
    return null
  }

  function renderField(field: Field) {
    const value = pathValue(draft, field.path)
    const id = `${fieldPrefix}-${field.path.replaceAll('.', '-')}`
    const autoNameField = automaticName && field.path === 'name'
    let hint = field.hint
    if (autoNameField) hint = pipeline ? '留空时使用源和目标数据源的名称。' : '留空时使用 MySQL 地址。'
    if (automaticName && field.path === 'host') hint = '默认端口为 3306，可在高级设置中修改。'
    if (newPipeline && ['source_id', 'target_id'].includes(field.path)) hint = undefined
    if (newPipeline && field.path === 'channel_id') hint = '已保存的管道跟随所属通道启停。'
    if (field.kind === 'password') hint = `${creating ? text.newSecretHint : text.secretHint}${hint ? `；${hint}` : ''}`
    const relationLocked =
      !creating &&
      ((resource === 'consistency_checks' && field.path === 'pipeline_id') ||
        (resource === 'sources' && field.path === 'node_id' && !!pathValue(entity, 'node_id')) ||
        (resource === 'pipelines' &&
          (field.path === 'channel_id' ||
            (['source_id', 'target_id'].includes(field.path) &&
              'parameters' in entity &&
              !pipelineEndpointsEditable(snapshot, entity)))) ||
        (resource === 'nodes' &&
          ['advertise', 'listen'].includes(field.path) &&
          'status' in entity &&
          entity.status === 'ONLINE'))
    const interpretationLocked =
      editingBlocked && field.path !== 'description' && !(resource === 'sources' && field.path === 'name')
    const identityLocked = sourceIdentityLocked && ['host', 'port', 'database'].includes(field.path)
    const common = {
      id,
      disabled:
        busy ||
        (field.path === 'repair_delete' && !pathValue(draft, 'auto_repair')) ||
        field.unsupported ||
        relationLocked ||
        interpretationLocked ||
        identityLocked ||
        (!creating &&
          resource === 'pipelines' &&
          [
            'parameters.selector_mode',
            'parameters.start_position.file',
            'parameters.start_position.offset',
            'parameters.start_position.gtid',
          ].includes(field.path)),
      required: (!autoNameField && field.required) || (creating && field.kind === 'password' && resource === 'users'),
      'aria-describedby': identityLocked ? `${fieldPrefix}-source-identity-hint` : hint ? `${id}-hint` : undefined,
    }
    let input
    if (field.kind === 'boolean') {
      input = (
        <label className="toggle-row">
          <input
            {...common}
            type="checkbox"
            checked={value === true}
            onChange={(event) => update(field.path, event.target.checked)}
          />
          <span>{field.label}</span>
        </label>
      )
    } else if (field.kind === 'references') {
      input = (
        <PipelineMappingSelector
          id={id}
          mappings={snapshot.mappings}
          selected={Array.isArray(value) ? (value as string[]) : []}
          disabled={Boolean(common.disabled)}
          onChange={(value) => update(field.path, value)}
          action={dependencyAction(field)}
        />
      )
    } else if (field.kind === 'select' || field.kind === 'reference') {
      let candidates = field.resource ? entityList(snapshot, field.resource) : []
      if (resource === 'pipelines' && field.resource === 'sources' && 'parameters' in entity)
        candidates = pipelineEndpointSources(snapshot, entity, field.path === 'source_id' ? 'source' : 'target')
          .filter((candidate) => !newPipeline || candidate.id !== (field.path === 'source_id' ? pipeline.target_id : pipeline.source_id))
      if (creating && resource === 'sources' && field.resource === 'nodes')
        candidates = snapshot.nodes.filter((node) => node.enabled)
      const options = field.resource
        ? candidates.map((item) => {
            const running = newPipeline && field.path === 'channel_id' && 'status' in item && item.status === 'START'
            const label = referenceLabel(snapshot, field.resource!, item.id)
            return { value: item.id, label: running ? `${label}（同步中）` : label, disabled: running }
          })
        : (field.options?.map((option) => ({ value: option, label: field.optionLabels?.[option] ?? text.options[option] ?? option, disabled: false })) ?? [])
      if (resource === 'users' && field.path === 'role') {
        options.push(...snapshot.roles.map((role) => ({ value: role.id, label: role.name, disabled: false })))
      }
      input = (
        <select
          {...common}
          value={typeof value === 'string' ? value : ''}
          onChange={(event) => update(field.path, event.target.value)}
        >
          {field.kind === 'reference' && <option value="">{candidates.length ? '请选择' : '暂无可选项'}</option>}
          {options.map((option) => (
            <option key={option.value} value={option.value} disabled={option.disabled || field.disabledOptions?.includes(option.value)}>
              {option.label}
            </option>
          ))}
        </select>
      )
    } else if (field.kind === 'node') {
      const ids: string[] = Array.isArray(value) ? value.filter((item): item is string => typeof item === 'string') : []
      input = (
        <select
          {...common}
          value={ids.length === 1 ? ids[0] : ''}
          onChange={(event) => update(field.path, event.target.value ? [event.target.value] : [])}
        >
          <option value="">—</option>
          {snapshot.nodes.map((node) => (
            <option key={node.id} value={node.id}>
              {node.name}
            </option>
          ))}
        </select>
      )
    } else if (field.kind === 'nodes') {
      const selected: string[] = Array.isArray(value) ? value : []
      const candidates = snapshot.nodes.filter((node) => node.id !== entity.id && (node.enabled || selected.includes(node.id)))
      const missing = selected.filter((id) => !candidates.some((node) => node.id === id))
      const options = [
        ...candidates.map((node) => ({ id: node.id, name: node.name, available: node.enabled })),
        ...missing.map((id) => ({ id, name: id, available: false })),
      ]
      input = (
        <div className="receiver-options" role="group" aria-labelledby={`${id}-label`} aria-describedby={common['aria-describedby']}>
          {options.length === 0 && <p className="callout">{text.nodeRelaysEmpty}</p>}
          {options.map(({ id, name, available }) => {
            const checked = selected.includes(id)
            return (
              <label key={id} className={`receiver-option${checked ? ' is-selected' : ''}${available ? '' : ' is-missing'}`}>
                <input
                  type="checkbox"
                  checked={checked}
                  disabled={common.disabled}
                  onChange={(event) => update(field.path, event.target.checked ? [...selected, id] : selected.filter((item) => item !== id))}
                />
                <span>{name}</span>
                {!available && <span className="receiver-kind">{text.nodeRelayUnavailable}</span>}
              </label>
            )
          })}
        </div>
      )
    } else if (field.kind === 'columns') {
      const columns: ColumnPair[] = Array.isArray(value) ? (value as ColumnPair[]) : []
      input = (
        <ColumnMappingEditor
          columns={columns}
          excluded={pathValue(draft, 'column_mode') === 'EXCLUDE'}
          disabled={busy}
          onChange={(columns) => update(field.path, columns)}
        />
      )
    } else if (field.kind === 'json') {
      input = (
        <textarea
          {...common}
          className="mono"
          rows={9}
          value={jsonInputs[field.path] ?? '{}'}
          onChange={(event) => setJSONInputs((current) => ({ ...current, [field.path]: event.target.value }))}
        />
      )
    } else if (field.kind === 'properties') {
      input = <PropertyEditor id={id} entries={properties} disabled={!!common.disabled} onChange={setProperties} />
    } else if (resource === 'scripts' && field.path === 'script') {
      input = (
        <>
          <LazyLuaEditor
            id={id}
            value={typeof value === 'string' ? value : ''}
            readOnly={Boolean(common.disabled)}
            ariaLabel={field.label}
            ariaDescribedBy={hint ? `${id}-hint` : undefined}
            onChange={(updateValue) => update(field.path, updateValue)}
          />
          <LuaScriptHelp editor onUse={common.disabled ? undefined : (example) => update(field.path, example.code)} />
        </>
      )
    } else if (field.kind === 'textarea') {
      input = (
        <textarea
          {...common}
          rows={resource === 'scripts' && field.path === 'script' ? 12 : 3}
          className={field.path === 'script' ? 'mono' : undefined}
          maxLength={field.maxLength}
          spellCheck={field.path === 'script' ? false : undefined}
          value={typeof value === 'string' ? value : ''}
          onChange={(event) => update(field.path, event.target.value)}
        />
      )
    } else if (field.kind === 'list') {
      input = field.multiline ? (
        <textarea
          {...common}
          className="mono"
          rows={4}
          spellCheck={false}
          value={listInputs[field.path] ?? ''}
          onChange={(event) => setListInputs((current) => ({ ...current, [field.path]: event.target.value }))}
        />
      ) : (
        <input
          {...common}
          value={listInputs[field.path] ?? ''}
          onChange={(event) => setListInputs((current) => ({ ...current, [field.path]: event.target.value }))}
        />
      )
    } else if (field.kind === 'number') {
      input = (
        <input
          {...common}
          type="number"
          min={field.min}
          max={field.max}
          step={field.path === 'threshold' ? 'any' : 1}
          value={typeof value === 'number' && Number.isFinite(value) ? value : ''}
          onChange={(event) => update(field.path, event.target.value === '' ? Number.NaN : Number(event.target.value))}
        />
      )
    } else {
      input = (
        <input
          {...common}
          type={field.kind === 'password' ? 'password' : 'text'}
          minLength={field.minLength}
          maxLength={field.maxLength}
          placeholder={autoNameField ? defaultName || '留空自动命名' : undefined}
          autoComplete={field.kind === 'password' ? 'new-password' : 'off'}
          value={typeof value === 'string' ? value : ''}
          onChange={(event) => update(field.path, event.target.value)}
        />
      )
    }
    return (
      <div
        className={`form-field ${field.multiline || ['textarea', 'columns', 'properties', 'json', 'references', 'nodes'].includes(field.kind ?? '') ? 'full-width' : ''}`}
        key={field.path}
      >
        {field.kind !== 'boolean' && field.kind !== 'columns' && (
          <label id={`${id}-label`} htmlFor={field.kind === 'properties' || field.kind === 'references' || field.kind === 'nodes' ? undefined : id}>
            {field.label}
            {common.required && <span className="required"> *</span>}
          </label>
        )}
        {input}
        {field.path !== 'mapping_ids' && dependencyAction(field)}
        {hint && <small id={`${id}-hint`}>{hint}</small>}
      </div>
    )
  }

  const fields = definitions[resource].fields.filter((field) => field.visible?.(draft) ?? true)
  const groups = new Map<string, Field[]>()
  const advanced = new Map<string, Field[]>()
  for (const field of fields) {
    let title = field.section ?? text.basic
    let optional = false
    if (resource === 'nodes' && field.path !== 'name') {
      optional = true
    }
    if (resource === 'channels' && field.path !== 'name') {
      title = field.path === 'description' ? text.basic : '同步策略'
      optional = true
    }
    if (resource === 'consistency_checks') optional = !['name', 'pipeline_id', 'enabled'].includes(field.path)
    if (resource === 'scripts') optional = ['timeout_ms', 'description'].includes(field.path)
    if (resource === 'users') optional = ['real_name', 'department', 'enabled'].includes(field.path)
    if (resource === 'sources' && (['port', 'charset', 'tls', 'properties', 'description'].includes(field.path) || (creating && field.path === 'name'))) {
      title = ['name', 'description'].includes(field.path) ? text.basic : '连接选项'
      optional = true
    }
    if (resource === 'pipelines') {
      const name = field.path.replace('parameters.', '')
      optional = field.path.startsWith('parameters.') || name === 'description'
      if (name === 'mapping_ids') title = '库表映射'
      if (
        [
          'fullsync_mode',
          'pending_max_bytes',
          'fullsync_rows_per_second',
          'max_write_qps',
          'max_events_per_second',
        ].includes(name)
      )
        title = '全量与限速'
      if (name.startsWith('skip_') || ['full_column_match', 'dry_run', 'use_table_transform', 'home'].includes(name))
        title = '异常与兼容'
    }
    const sections = optional ? advanced : groups
    if (!sections.has(title)) sections.set(title, [])
    sections.get(title)!.push(field)
  }
  const sections = newPipeline ? [text.assignment, '库表映射', text.basic]
    : resource === 'pipelines' ? [text.basic, text.assignment, '库表映射'] : [...groups.keys()]
  function renderGroup(title: string, fields: Field[], folded = false) {
    return (
      <fieldset key={title}>
        <legend>{title}</legend>
        <div className={folded ? 'form-grid p-0!' : 'form-grid'}>{fields.map(renderField)}</div>
      </fieldset>
    )
  }
  return (
    <Modal
      title={`${creating ? text.add : text.edit} ${pageTitle(resource)}`}
      description={text.descriptions[resource]}
      onClose={onClose}
      drawer={resource !== 'users'}
      wide={resource !== 'users'}
      dirty={dirty}
      busy={busy}
      persistent
    >
      <form
        onSubmit={(event) => void submit(event)}
        onInvalidCapture={(event) => {
          if (event.target instanceof HTMLElement) {
            const details = event.target.closest('details')
            if (details) details.open = true
          }
        }}
      >
        <div className="dialog-body">
          {!creating && (
            <p className="entity-id">
              {text.id}：{entity.id}
            </p>
          )}
          {resource === 'nodes' && <p className="callout">{text.nodeProvisioningHint}</p>}
          {newPipeline && !snapshot.nodes.some((node) => node.enabled) && user && accessible('nodes', user.role, snapshot.roles) && (
            <p className="callout">请先部署一个可访问源库和目标库的节点。{' '}
              <button type="button" className="text-link" onClick={() => navigate('nodes')}>前往节点管理</button>
            </p>
          )}
          {!creating && resource === 'sources' && <p className="callout">{text.editRunningHint}</p>}
          {sourceIdentityLocked && (
            <p id={`${fieldPrefix}-source-identity-hint`} className="callout">
              {text.sourceIdentityHint}
            </p>
          )}
          {sections.map((title) => renderGroup(title, groups.get(title) ?? []))}
          {advanced.size > 0 && (
            <details className="config-fold" ref={advancedSettings}>
              <summary>高级设置</summary>
              <div className="px-4 py-3">
                {[...advanced].map(([title, fields]) => renderGroup(title, fields, true))}
              </div>
            </details>
          )}
          {error && (
            <div ref={errorBox} className="form-error" role="alert">
              {error}
            </div>
          )}
        </div>
        <div className="dialog-footer">
          <CancelEdit busy={busy} />
          <button className="button primary" type="submit" disabled={busy}>
            {busy ? text.saving : text.save}
          </button>
        </div>
      </form>
      {dependency && (
        <EntityEditor
          resource={dependency.resource}
          entity={defaultEntity(dependency.resource)}
          creating
          onClose={() => setDependency(undefined)}
          onSaved={(saved) => {
            if (dependency.field === 'mapping_ids') {
              const selected = pipeline?.mapping_ids ?? []
              update(dependency.field, selected.includes(saved.id) ? selected : [...selected, saved.id])
            } else {
              update(dependency.field, saved.id)
            }
          }}
        />
      )}
      {review && (
        <Modal
          title={review.title}
          description="请核对本次保存的影响范围。"
          persistent
          busy={busy}
          onClose={() => setReview(undefined)}
        >
          <div className="dialog-body">
            <strong className="wrap">{review.summary}</strong>
            <p className="callout">{review.warning}</p>
            {error && (
              <p className="form-error" role="alert">
                {error}
              </p>
            )}
          </div>
          <div className="dialog-footer">
            <button
              type="button"
              className="button secondary"
              autoFocus
              disabled={busy}
              onClick={() => setReview(undefined)}
            >
              返回修改
            </button>
            <button
              type="button"
              className={'button ' + (resource === 'users' ? 'primary' : 'destructive')}
              disabled={busy}
              onClick={() => void save(review.result)}
            >
              确认保存
            </button>
          </div>
        </Modal>
      )}
    </Modal>
  )
}
