import { PageTabs } from './PageTabs'
import { useState } from 'react'
import { ArrowUpRight, Download, KeyRound, Pause, Pencil, Play, Plus, Square, Terminal, Trash2, X } from 'lucide-react'
import { accessible } from '../navigation'
import { ActionMenu, MenuAction } from './ActionMenu'
import { PageHeading } from './PageHeading'
import { Direction, PipelineInspector, PipelineState } from './Health'
import { activeCommand, pipelineViews, needsAttention } from '../operations'
import { FilterSelect, SearchField, ResetFilters } from './Filters'
import { canWrite, commandFeature, entityList } from '../model'
import type { ChannelState, CommandAction, DataSource, Entity, Node, Page, Resource } from '../model'
import { text, pageTitle } from '../i18n'
import { defaultEntity, definitions, displayValue, fieldLabel, pathValue, referenceLabel } from '../schema'
import { useConsole } from '../store'
import { Badge, DataTable, Modal, Pagination } from './UI'
import { formatDate } from '../format'
import type { TableColumn } from './UI'
import { CheckStatus, ConsistencyResults } from './ConsistencyResults'
import { EntityEditor } from './EntityEditor'
import { MetadataBrowser } from './MetadataBrowser'
import { CommandEditor } from './CommandEditor'
import { pipelineRestartNodes, pipelineSelectNode, sourceOwnerNode } from '../selectors'
import { ruleState } from '../alarm'
import { LuaScriptHelp } from './LuaScriptHelp'
import { LazyLuaEditor } from './LazyLuaEditor'
import { MappingDetails } from './MappingDetails'

const stateLabel = (status: ChannelState) =>
  status === 'START' ? text.start : status === 'PAUSE' ? text.pause : text.stop

const emptyHints: Record<Resource, string> = {
  nodes: '注册节点后下载部署包。节点在能够访问 MySQL 的机器上运行。',
  sources: '添加源库和目标库的 MySQL 连接。两个连接可以由同一个节点访问。',
  channels: '同一通道的管道一起启动、暂停和停止。独立启停的同步任务各用一个通道。',
  pipelines: '选择源和目标数据源、库表映射及所属通道。缺少的配置可在表单内直接新建。',
  mappings: '明确同步哪些库表，以及数据写入目标库的哪个位置。',
  consistency_checks: '选择已有管道检查两端数据差异。',
  scripts: '需要过滤或转换数据时，可以给库表映射关联 Lua 脚本。',
  users: '添加控制台账号，并按职责选择角色。',
  alarm_rules: '为已有管道设置告警条件和通知接收人。',
  notification_receivers: '添加钉钉、飞书、企业微信或 Webhook 接收通知。',
}

export function ResourcePage({ resource }: { resource: Resource }) {
  const snapshot = useConsole((state) => state.snapshot)
  const user = useConsole((state) => state.user)
  const initialFilter = useConsole((state) => state.filter)
  const view = useConsole((state) => state.view)
  const navigate = useConsole((state) => state.navigate)
  const busy = useConsole((state) => state.busy)
  const runCheck = useConsole((state) => state.runCheck)
  const remove = useConsole((state) => state.remove)
  const forceRemoveNode = useConsole((state) => state.forceRemoveNode)
  const changeState = useConsole((state) => state.channelState)
  const downloadNode = useConsole((state) => state.downloadNode)
  const resetNodeCredentials = useConsole((state) => state.resetNodeCredentials)
  const [search, setSearch] = useState('')
  const [relation, setRelation] = useState(initialFilter)
  const [status, setStatus] = useState('')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const [editing, setEditing] = useState<{ entity: Entity; creating: boolean } | null>(null)
  const [justSaved, setJustSaved] = useState<Entity | null>(null)
  const [deleting, setDeleting] = useState<Entity | null>(null)
  const [resetting, setResetting] = useState<Node | null>(null)
  const [opened, setViewing] = useState<Entity | null>(null)
  const viewingID = opened?.id || (view === 'details' ? initialFilter : '')
  const viewing = viewingID ? entityList(snapshot, resource).find((item) => item.id === viewingID) : undefined
  const [stateChange, setStateChange] = useState<{ id: string; status: ChannelState } | null>(null)
  const [commandContext, setCommandContext] = useState<{
    node: Node
    action: CommandAction
    pipeline?: string
    source?: string
  } | null>(null)
  const [metadataSource, setMetadataSource] = useState<DataSource | null>(null)
  const write = canWrite(user, resource, snapshot.roles)
  const readable = (page: Page) => !!user && accessible(page, user.role, snapshot.roles)
  const [actionError, setActionError] = useState('')
  const [role, setRole] = useState('')
  const tabs: [string, string][] =
    resource === 'scripts'
      ? [
          ['scripts', '脚本管理'],
          ['guide', '使用说明'],
        ]
      : resource === 'consistency_checks'
        ? [
            ['config', '检查配置'],
            ['results', '差异与结果'],
          ]
        : []
  const secondary = !!tabs.length && view === tabs[1]?.[0]
  const viewingMapping = resource === 'mappings' && viewing && 'source_table' in viewing ? viewing : undefined
  const list = entityList(snapshot, resource)
  const addLabel = resource === 'nodes' ? '新建节点' : resource === 'users' ? '新建账号' : `${text.add}${pageTitle(resource)}`
  const needsNode = ['sources', 'pipelines'].includes(resource) && readable('nodes') && !snapshot.nodes.some(node => node.enabled)
  const needsPipeline = ['consistency_checks', 'alarm_rules'].includes(resource) && readable('pipelines') && snapshot.pipelines.length === 0
  const canCreate = write && !needsNode && !needsPipeline
  const copyingChannels = new Set<string>()
  const pipelineCounts = new Map<string, number>()
  if (resource === 'channels') {
    const active = new Set(
      snapshot.commands.filter((c) => c.action === 'full-sync' && activeCommand(c)).map((c) => c.pipeline_id),
    )
    for (const pipeline of snapshot.pipelines) {
      const id = pipeline.channel_id
      if (active.has(pipeline.id)) copyingChannels.add(id)
      pipelineCounts.set(id, (pipelineCounts.get(id) ?? 0) + 1)
    }
  }
  const views = resource === 'pipelines' ? pipelineViews(snapshot) : undefined
  const relationField =
    resource === 'consistency_checks' || resource === 'alarm_rules'
      ? 'pipeline_id'
      : resource === 'pipelines'
        ? 'channel_id'
        : resource === 'sources'
          ? 'node_id'
          : ''
  const relationList =
    resource === 'pipelines' ? snapshot.channels : resource === 'sources' ? snapshot.nodes : snapshot.pipelines
  const relationName = resource === 'pipelines' ? text.channel : resource === 'sources' ? text.node : text.pipeline
  const focused = Boolean(relation && (!relationField || !relationList.some((item) => item.id === relation)))
  const term = search.trim().toLocaleLowerCase()
  const statusKeys =
    resource === 'pipelines'
      ? ['ATTENTION', 'RUNNING', 'FULL_SYNC', 'PAUSE', 'STOP', 'ERROR', 'OFFLINE', 'WAITING']
      : resource === 'channels'
        ? ['START', 'FULL_SYNC', 'PAUSE', 'STOP']
        : resource === 'nodes'
          ? ['ONLINE', 'OFFLINE', 'DISABLED', 'WAITING']
          : resource === 'alarm_rules'
            ? ['ALARMING', 'RECOVERED', 'NORECORD']
            : resource === 'users' || resource === 'consistency_checks'
              ? ['ENABLED', 'DISABLED']
              : []
  function stateOf(entity: Entity) {
    if (resource === 'channels' && copyingChannels.has(entity.id)) return 'FULL_SYNC'
    if (resource === 'nodes' && !pathValue(entity, 'enabled')) return 'DISABLED'
    if (resource === 'alarm_rules') return ruleState(snapshot, entity.id)
    if (resource === 'users' || resource === 'consistency_checks')
      return pathValue(entity, 'enabled') ? 'ENABLED' : 'DISABLED'
    return views?.get(entity.id)?.state || String(pathValue(entity, 'status') || 'WAITING').toUpperCase()
  }
  const filtered = list.filter((entity) => {
    const row = views?.get(entity.id)
    if (role && pathValue(entity, 'role') !== role) return false
    if (relation && (focused ? entity.id !== relation : pathValue(entity, relationField) !== relation)) return false
    if (status && (status === 'ATTENTION' ? !row || !needsAttention(row) : stateOf(entity) !== status)) return false
    if (!term) return true
    // 只检索页面可见值，避免隐藏凭据、JSON 字段名或配置默认值造成误匹配。
    const state = statusKeys.length ? stateOf(entity) : ''
    const values = [entity.id, pathValue(entity, 'description'), state, text.states[state]]
    if (row)
      values.push(
        row.pipeline.parameters.conflict_policy,
        row.pipeline.parameters.sync_ddl ? 'DML + DDL' : 'DML',
        row.pipeline.parameters.dry_run ? '试运行' : '',
      )
    if (resource === 'sources' && 'host' in entity)
      values.push(entity.host + ':' + entity.port, entity.database, entity.charset)
    if (resource === 'nodes' && 'advertise' in entity)
      values.push(entity.advertise, entity.listen, entity.system?.os, entity.system?.architecture)
    if (resource === 'scripts' && 'script' in entity) values.push(entity.script)
    if (resource === 'mappings' && 'script_id' in entity && entity.script_id)
      values.push(referenceLabel(snapshot, 'scripts', entity.script_id))
    if (values.some((value) => typeof value === 'string' && value.toLocaleLowerCase().includes(term))) return true
    return definitions[resource].columns.some(
      (path) => path !== 'status' && displayValue(snapshot, resource, entity, path).toLocaleLowerCase().includes(term),
    )
  })
  function newEntity() {
    let entity = defaultEntity(resource)
    if (relation && relationField && !focused) entity = { ...entity, [relationField]: relation }
    return entity
  }
  function create() {
    setEditing({ entity: newEntity(), creating: true })
  }
  function closeEditor() {
    setEditing(null)
    if (view === 'new') navigate(resource, initialFilter, '', true)
  }
  function closeDetails() {
    setViewing(null)
    if (view === 'details') navigate(resource, initialFilter, '', true)
  }
  const activeEditor = editing ?? (canCreate && view === 'new' ? { entity: newEntity(), creating: true } : undefined)
  const maxPage = Math.max(0, Math.ceil(filtered.length / pageSize) - 1)
  const currentPage = Math.min(page, maxPage)
  const paths = resource === 'pipelines' ? ['name', 'route', 'status', 'mapping_ids']
    : resource === 'nodes' ? ['name', 'status', 'last_seen']
      : resource === 'channels' ? ['name', 'status'] : definitions[resource].columns
  const columns: TableColumn<Entity>[] = paths.map((path, index) => ({
    title: path === 'route' ? '源库 → 目标库' : fieldLabel(resource, path),
    render: (entity) => {
      const value = displayValue(snapshot, resource, entity, path)
      const view = views?.get(entity.id)
      if (view) {
        if (path === 'status') return <PipelineState row={view} />
        if (path === 'route') return <Direction row={view} />
      }
      if (path === 'status') return <Badge value={stateOf(entity)} />
      if (path === 'enabled') return <Badge value={pathValue(entity, 'enabled') ? 'ENABLED' : 'DISABLED'} />
      if (resource === 'sources' && path === 'host' && 'port' in entity)
        return (
          <div className="entity-name">
            <strong className="mono">
              {value}:{entity.port}
            </strong>
            <span>
              {entity.charset}
              {entity.tls && ' · TLS'}
            </span>
          </div>
        )
      if (path === 'check_status')
        return <CheckStatus state={snapshot.consistency_states.find((item) => item.id === entity.id)} />
      if (path === 'alarm_state') return <Badge value={ruleState(snapshot, entity.id)} />
      if (path === 'last_seen')
        return <span className="mono subtle">{formatDate(String(pathValue(entity, path)))}</span>
      if (index === 0)
        return (
          <div className="entity-name">
            <button className="text-link" onClick={() => setViewing(entity)}>
              {value}
            </button>
            {view && readable('channels') && (
              <button className="entity-ref" onClick={() => navigate('channels', view.pipeline.channel_id)}>
                {view.channel?.name || '未绑定通道'}
                <ArrowUpRight size={12} />
              </button>
            )}
          </div>
        )
      if (path === 'mapping_ids' && 'mapping_ids' in entity && readable('mappings'))
        return (
          <div className="mapping-reference-links">
            {entity.mapping_ids?.slice(0, 2).map((id) => (
              <button className="text-link" key={id} onClick={() => navigate('mappings', id)}>
                {referenceLabel(snapshot, 'mappings', id)}
              </button>
            ))}
            {entity.mapping_ids?.length > 2 && (
              <button className="text-link" onClick={() => setViewing(entity)}>
                另 {entity.mapping_ids.length - 2} 条
              </button>
            )}
          </div>
        )
      if (path === 'pipeline_id' && 'pipeline_id' in entity && readable('pipelines'))
        return (
          <button className="text-link" onClick={() => navigate('pipelines', entity.pipeline_id)}>
            {value}
          </button>
        )
      if (resource === 'sources' && path === 'node_id' && pathValue(entity, path) && readable('nodes'))
        return (
          <button className="text-link" onClick={() => navigate('nodes', String(pathValue(entity, path)))}>
            {value}
          </button>
        )
      return <span className={path.includes('nodes') ? 'node-tags' : ''}>{value}</span>
    },
  }))
  if (resource === 'channels' && readable('pipelines'))
    columns.splice(2, 0, {
      title: '关联管道',
      render: (entity) => (
        <button className="text-link" onClick={() => navigate('pipelines', entity.id)}>
          {pipelineCounts.get(entity.id) ?? 0} 条管道
          <ArrowUpRight size={13} />
        </button>
      ),
    })
  columns.push({
    title: text.actions,
    render: (entity) => {
      const selector = views && pipelineSelectNode(snapshot, entity.id)
      const view = views?.get(entity.id)
      const restartNode = view && pipelineRestartNodes(snapshot, view.pipeline)[0]?.node
      const owner = resource === 'sources' ? sourceOwnerNode(snapshot, entity as DataSource) : undefined
      const title = referenceLabel(snapshot, resource, entity.id)
      const running = stateOf(entity) === 'START'
      const status = running ? 'PAUSE' : 'START'
      const emptyChannel = resource === 'channels' && readable('pipelines') && !pipelineCounts.has(entity.id)
      const commands = [
        ['full-sync', text.fullSync],
        ['cancel-full-sync', text.cancelFullSync],
        ['sync-keys', text.syncKeys],
        ['delete-keys', text.deleteKeys],
        ['reset-position', text.resetPosition],
        ['delete-position', text.deletePosition],
        ['restart', text.restart],
      ] as const
      const permittedCommands = commands.filter(([action]) => canWrite(user, commandFeature(action), snapshot.roles))
      const more =
        write ||
        (view &&
          (readable('logs') ||
            readable('metrics') ||
            readable('consistency_checks') ||
            readable('commands') ||
            permittedCommands.length > 0)) ||
        (resource === 'nodes' && (readable('sources') || canWrite(user, 'commands', snapshot.roles)))
      return (
        <div className="row-actions">
          {emptyChannel && canWrite(user, 'pipelines', snapshot.roles) && (
            <button className="text-link" onClick={() => navigate('pipelines', entity.id, 'new')}>
              <Plus size={14} />添加管道
            </button>
          )}
          {resource === 'channels' && write && !emptyChannel && (
            <button
              className="text-link"
              disabled={busy || stateOf(entity) === 'FULL_SYNC'}
              onClick={() => {
                setActionError('')
                setStateChange({ id: entity.id, status })
              }}
            >
              {running ? <Pause size={13} /> : <Play size={13} />}
              {running ? text.pause : stateOf(entity) === 'PAUSE' ? '恢复' : text.start}
            </button>
          )}
          {resource === 'nodes' && write && (
            <button
              className="text-link"
              title={text.downloadNodePackageHint}
              disabled={busy}
              onClick={() => void downloadNode(entity.id)}
            >
              <Download size={14} />
              {text.downloadNodePackage}
            </button>
          )}
          {resource === 'consistency_checks' && write && (
            <button
              className="text-link"
              disabled={busy || snapshot.consistency_states.some((item) => item.id === entity.id && item.cycle)}
              onClick={() => void runCheck(entity.id)}
            >
              {text.runCheck}
            </button>
          )}
          {view && (
            <>
              {readable('logs') && (
                <button className="text-link" onClick={() => navigate('logs', entity.id)}>
                  日志
                </button>
              )}
              {readable('positions') && (
                <button className="text-link" onClick={() => navigate('positions', entity.id)}>
                  位点
                </button>
              )}
            </>
          )}
          {resource === 'sources' && write && (
            <button
              className="text-link"
              title={!owner ? text.ownershipMissing : text.sourceExecutionNode}
              disabled={busy || !owner}
              onClick={() => {
                if (owner) setCommandContext({ node: owner, action: 'test-source', source: entity.id })
              }}
            >
              {text.testSource}
            </button>
          )}
          {more && (
            <ActionMenu label={title}>
              {write && (
                <MenuAction disabled={busy} onClick={() => setEditing({ entity, creating: false })}>
                  <Pencil size={14} />
                  {text.edit}
                </MenuAction>
              )}
              {resource === 'nodes' && (
                <>
                  {readable('sources') && (
                    <MenuAction onClick={() => navigate('sources', entity.id)}>关联数据源</MenuAction>
                  )}
                  {canWrite(user, 'commands', snapshot.roles) && (
                    <MenuAction
                      disabled={busy || !pathValue(entity, 'enabled')}
                      onClick={() => setCommandContext({ node: entity as Node, action: 'restart' })}
                    >
                      <Terminal size={14} />
                      {text.execute}
                    </MenuAction>
                  )}
                  {write && (
                    <MenuAction
                      danger
                      disabled={busy}
                      onClick={() => {
                        setActionError('')
                        setResetting(entity as Node)
                      }}
                    >
                      <KeyRound size={14} />
                      {text.resetNodeCredentials}
                    </MenuAction>
                  )}
                </>
              )}
              {resource === 'channels' && write && (
                <MenuAction
                  danger
                  disabled={busy || pathValue(entity, 'status') === 'STOP'}
                  onClick={() => {
                    setActionError('')
                    setStateChange({ id: entity.id, status: 'STOP' })
                  }}
                >
                  <Square size={13} />
                  {text.stop}
                </MenuAction>
              )}
              {resource === 'sources' && write && (
                <MenuAction disabled={busy || !owner} onClick={() => setMetadataSource(entity as DataSource)}>
                  {text.metadata}
                </MenuAction>
              )}
              {view && (
                <>
                  {readable('logs') && (
                    <MenuAction onClick={() => navigate('logs', entity.id, 'etl')}>ETL 追踪</MenuAction>
                  )}
                  {readable('metrics') && (
                    <MenuAction onClick={() => navigate('metrics', entity.id)}>指标分析</MenuAction>
                  )}
                  {readable('consistency_checks') && (
                    <MenuAction onClick={() => navigate('consistency_checks', entity.id)}>
                      {text.consistency_checks}
                    </MenuAction>
                  )}
                  {readable('commands') && (
                    <MenuAction onClick={() => navigate('commands', entity.id)}>执行记录</MenuAction>
                  )}
                  {permittedCommands.map(([action, label]) => {
                    if (
                      (action === 'cancel-full-sync' && view.state !== 'FULL_SYNC') ||
                      (action === 'full-sync' && view.state === 'FULL_SYNC')
                    )
                      return null
                    const blocked = action === 'delete-position' && view.channel?.status !== 'STOP'
                    const executionNode = action === 'restart' ? restartNode : selector
                    return (
                      <MenuAction
                        key={action}
                        disabled={busy || !executionNode || blocked}
                        title={
                          blocked
                            ? text.deletePositionStop
                            : action === 'reset-position'
                              ? '手动指定恢复时的增量起点'
                              : action === 'delete-position'
                                ? '下次启动时从源库最新位点开始'
                                : undefined
                        }
                        danger={
                          action === 'restart' || action.startsWith('delete') || action.startsWith('reset') || action.startsWith('cancel')
                        }
                        onClick={() => {
                          if (executionNode) setCommandContext({ node: executionNode, action, pipeline: entity.id })
                        }}
                      >
                        {label}
                      </MenuAction>
                    )
                  })}
                </>
              )}
              {write && (
                <MenuAction
                  danger
                  disabled={busy}
                  onClick={() => {
                    setActionError('')
                    setDeleting(entity)
                  }}
                >
                  <Trash2 size={14} />
                  {text.remove}
                </MenuAction>
              )}
            </ActionMenu>
          )}
        </div>
      )
    },
  })

  const emptyList = !secondary && list.length === 0
  const createBlockedBy = needsNode ? 'nodes' : needsPipeline ? 'pipelines' : undefined
  const blockedTitle = needsNode ? '先部署节点' : needsPipeline ? '先创建同步管道' : ''
  const savedOwner = justSaved && 'host' in justSaved ? sourceOwnerNode(snapshot, justSaved) : undefined
  const savedTitle = justSaved && 'name' in justSaved ? justSaved.name : ''

  const listContent = (
    <>
      {emptyList && (
        <section className="panel setup-empty">
          <h2>{write && createBlockedBy ? blockedTitle : `还没有${pageTitle(resource)}`}</h2>
          <p>{write && needsNode ? '数据源由所属节点访问。先注册节点并生成部署包。' : write && needsPipeline ? '该配置需要绑定到已有同步管道。' : emptyHints[resource]}</p>
          <div className="row-actions">
            {canCreate && <button className="button primary" onClick={create}><Plus size={16} />{addLabel}</button>}
            {write && createBlockedBy && (
              <button className="button primary" onClick={() => navigate(createBlockedBy)}>
                {needsNode ? '打开节点管理' : '打开同步管道'}<ArrowUpRight size={15} />
              </button>
            )}
            {resource === 'scripts' && <button className="button secondary" onClick={() => navigate('scripts', '', 'guide')}>查看脚本示例</button>}
          </div>
        </section>
      )}
      {!emptyList && !(resource === 'scripts' && secondary) && (
        <section className="panel resource-panel">
          <div className="table-toolbar">
            <SearchField
              label={text.search}
              value={search}
              onChange={(value) => {
                setSearch(value)
                setPage(0)
              }}
            />
            {focused && (
              <button
                className="button secondary small"
                onClick={() => {
                  setRelation('')
                  setPage(0)
                }}
              >
                {referenceLabel(snapshot, resource, relation)} <X size={13} aria-label={text.clearFilter} />
              </button>
            )}
            {relationField && !focused && (
              <FilterSelect
                label={relationName}
                value={relation}
                onChange={(value) => {
                  setRelation(value)
                  setPage(0)
                }}
                options={relationList.map((item) => ({ value: item.id, label: item.name }))}
              />
            )}
            {resource === 'users' && (
              <FilterSelect
                label={text.role}
                value={role}
                onChange={(value) => {
                  setRole(value)
                  setPage(0)
                }}
                options={[
                  ...['ADMIN', 'OPERATOR', 'VIEWER'].map((value) => ({ value, label: text.options[value]! })),
                  ...snapshot.roles.map((r) => ({ value: r.id, label: r.name })),
                ]}
              />
            )}
            {statusKeys.length > 0 && (
              <FilterSelect
                label={text.status}
                value={status}
                options={statusKeys.map((value) => ({
                  value,
                  label: value === 'ATTENTION' ? '需关注' : (text.states[value] ?? value),
                }))}
                onChange={(value) => {
                  setStatus(value)
                  setPage(0)
                }}
              />
            )}
            <ResetFilters
              active={!!(search || status || role || relation)}
              onReset={() => {
                setSearch('')
                setStatus('')
                setRole('')
                setRelation('')
                setPage(0)
                if (initialFilter) navigate(resource, '', view)
              }}
            />
          </div>
          {!secondary && (
            <>
              <DataTable
                columns={columns}
                rows={filtered.slice(currentPage * pageSize, (currentPage + 1) * pageSize)}
                rowKey={(entity) => entity.id}
                empty={search || relation || status || role ? text.noMatches : '暂无' + pageTitle(resource)}
              />
              <Pagination
                total={filtered.length}
                page={currentPage}
                pageSize={pageSize}
                onPage={setPage}
                onPageSize={(size) => {
                  setPageSize(size)
                  setPage(0)
                }}
              />
            </>
          )}
        </section>
      )}
      {resource === 'consistency_checks' && secondary && (
        <ConsistencyResults
          ids={new Set(filtered.map((item) => item.id))}
          resetKey={JSON.stringify([relation, term, status])}
        />
      )}
      {resource === 'scripts' && secondary && (
        <LuaScriptHelp
          onUse={
            write && !busy
              ? (example) =>
                  setEditing({
                    creating: true,
                    entity: {
                      id: '',
                      name: example.title,
                      description: example.description,
                      script: example.code,
                      timeout_ms: 100,
                    },
                  })
              : undefined
          }
        />
      )}
    </>
  )
  return (
    <>
      <PageHeading page={resource}>
        {resource === 'pipelines' && list.length > 0 && readable('topology') && (
          <button className="button secondary" onClick={() => navigate('topology')}>
            同步拓扑
          </button>
        )}
        {canCreate && !emptyList && (
          <button className="button primary" onClick={create}>
            <Plus size={16} />
            {addLabel}
          </button>
        )}
      </PageHeading>
      {write && createBlockedBy && !emptyList && (
        <section className="panel setup-next">
          <div><strong>{blockedTitle}</strong><p>现有配置可继续查看。新增配置需要先补齐依赖。</p></div>
          <button className="button secondary" onClick={() => navigate(createBlockedBy)}>{needsNode ? '打开节点管理' : '打开同步管道'}</button>
        </section>
      )}
      {justSaved && savedTitle && ['nodes', 'sources', 'channels', 'mappings', 'pipelines'].includes(resource) && (
        <section className="panel setup-next" aria-label="下一步">
          <div>
            <strong>{resource === 'nodes' ? `部署 ${savedTitle}` : `已创建 ${savedTitle}`}</strong>
            <p>{resource === 'nodes' ? <>下载并解压部署包，在节点机器上运行 <code>./xdts node --config node.yaml</code>。</>
              : resource === 'sources' ? '在所属节点测试能否连接 MySQL，再创建同步管道。'
                : resource === 'channels' ? '添加从源库到目标库的同步管道。'
                  : resource === 'mappings' ? '在管道中选择这条映射以同步对应的表。'
                    : '需要复制已有数据时，先执行全量同步。只同步后续变更时，在所属通道启动增量。'}</p>
          </div>
          <div className="row-actions">
            {resource === 'nodes' && <button className="button primary" disabled={busy} onClick={() => void downloadNode(justSaved.id)}><Download size={15} />{text.downloadNodePackage}</button>}
            {resource === 'sources' && savedOwner && <button className="button secondary" disabled={busy} onClick={() => setCommandContext({ node: savedOwner, action: 'test-source', source: justSaved.id })}>{text.testSource}</button>}
            {resource === 'sources' && snapshot.sources.length < 2 && <button className="button primary" onClick={create}>添加另一个数据源</button>}
            {(['channels', 'mappings'].includes(resource) || (resource === 'sources' && snapshot.sources.length >= 2)) &&
              readable('pipelines') && canWrite(user, 'pipelines', snapshot.roles) && (
                <button className="button primary" onClick={() => navigate('pipelines', resource === 'channels' ? justSaved.id : '', 'new')}>新建同步管道</button>
              )}
            {resource === 'pipelines' && readable('fullsync') && <button className="button primary" onClick={() => navigate('fullsync', justSaved.id)}>前往全量同步</button>}
            {resource === 'pipelines' && 'channel_id' in justSaved && readable('channels') && <button className="button secondary" onClick={() => navigate('channels', justSaved.channel_id)}>管理所属通道</button>}
            <button type="button" className="icon-button" aria-label="关闭下一步提示" onClick={() => setJustSaved(null)}><X size={17} /></button>
          </div>
        </section>
      )}
      {tabs.length ? (
        <PageTabs
          standalone
          page={resource}
          label={pageTitle(resource) + '视图'}
          value={tabs[secondary ? 1 : 0]![0]}
          tabs={tabs}
        >
          {listContent}
        </PageTabs>
      ) : (
        listContent
      )}
      {metadataSource && <MetadataBrowser source={metadataSource} onClose={() => setMetadataSource(null)} />}
      {activeEditor && (
        <EntityEditor
          resource={resource}
          entity={activeEditor.entity}
          creating={activeEditor.creating}
          onClose={closeEditor}
          onSaved={(saved) => {
            if (activeEditor.creating) setJustSaved(saved)
            if (secondary) navigate(resource, initialFilter)
          }}
        />
      )}
      {viewing && (
        <Modal
          title={viewingMapping ? text.mappingDetails : referenceLabel(snapshot, resource, viewing.id)}
          description={viewingMapping ? text.descriptions.mappings : undefined}
          onClose={closeDetails}
          drawer
          wide
          className={viewingMapping ? 'mapping-dialog' : undefined}
        >
          <div className="dialog-body">
            {views?.has(viewing.id) && <PipelineInspector row={views.get(viewing.id)!} />}
            {viewingMapping ? (
              <MappingDetails mapping={viewingMapping} snapshot={snapshot} />
            ) : (
              <details className="config-fold setup-technical" open={resource !== 'pipelines'}>
                <summary>{resource === 'pipelines' ? '管道配置' : '配置详情'}</summary>
                <dl className="entity-details">
                  {definitions[resource].fields
                    .filter((field) => field.kind !== 'password' && (field.visible?.(viewing) ?? true))
                    .map((field) => {
                      const value = pathValue(viewing, field.path)
                      let display = displayValue(snapshot, resource, viewing, field.path)
                      if (
                        resource === 'nodes' &&
                        field.path === 'advertise' &&
                        (!value || /\.xdts\.invalid:\d+$/.test(String(value)))
                      )
                        display = '自动发现'
                      if (field.multiline && Array.isArray(value)) display = value.join('\n') || '—'
                      if (field.kind === 'columns' && Array.isArray(value))
                        display =
                          value
                            .map((item) =>
                              item && typeof item === 'object' && 'source' in item && 'target' in item
                                ? `${String(item.source)} → ${String(item.target)}`
                                : '',
                            )
                            .join('\n') || '—'
                      if (field.kind === 'json') display = JSON.stringify(value ?? {}, null, 2)
                      if (field.kind === 'properties' && value && typeof value === 'object')
                        display =
                          Object.entries(value)
                            .map(([key, item]) => `${key} = ${String(item)}`)
                            .join('\n') || '—'
                      const rendered =
                        resource === 'scripts' && field.path === 'script' ? (
                          <LazyLuaEditor
                            value={typeof value === 'string' ? value : ''}
                            readOnly
                            ariaLabel={field.label}
                          />
                        ) : field.resource &&
                          ['nodes', 'sources'].includes(field.resource) &&
                          readable(field.resource) &&
                          typeof value === 'string' &&
                          value ? (
                          <button className="text-link" onClick={() => navigate(field.resource!, value)}>
                            {display}
                          </button>
                        ) : (
                          display
                        )
                      return (
                        <div key={field.path}>
                          <dt>{field.label}</dt>
                          <dd
                            className={resource === 'scripts' && field.path === 'script' ? 'script-detail' : undefined}
                          >
                            {rendered}
                          </dd>
                        </div>
                      )
                    })}
                </dl>
                {resource === 'nodes' && (viewing as Node).system && (
                  <>
                    <h3>{text.systemInfo}</h3>
                    <dl className="entity-details">
                      {Object.entries((viewing as Node).system!).map(([key, value]) => (
                        <div key={key}>
                          <dt>
                            {(
                              {
                                os: text.os,
                                architecture: text.architecture,
                                cpus: text.cpus,
                                goroutines: text.goroutines,
                                heap_alloc: text.heapAlloc,
                                heap_sys: text.heapSys,
                                uptime_seconds: text.uptime,
                                workers: text.workers,
                                version: text.runtimeVersion,
                              } as Record<string, string>
                            )[key] ?? key}
                          </dt>
                          <dd>{value}</dd>
                        </div>
                      ))}
                    </dl>
                  </>
                )}
              </details>
            )}
            <details className="config-fold setup-technical">
              <summary>资源标识</summary>
              <p className="mono wrap px-4 py-3">{viewing.id}</p>
            </details>
          </div>
          <div className="dialog-footer">
            <button className="button secondary" aria-label="返回列表" onClick={closeDetails}>
              {text.close}
            </button>
            {write && (
              <button
                className="button primary"
                disabled={busy}
                onClick={() => {
                  closeDetails()
                  setEditing({ entity: viewing, creating: false })
                }}
              >
                <Pencil size={16} />
                {text.edit}
              </button>
            )}
          </div>
        </Modal>
      )}
      {deleting && (
        <Modal
          title={`${text.remove} · ${pageTitle(resource)}`}
          description={text.confirmDelete}
          busy={busy}
          persistent
          onClose={() => setDeleting(null)}
        >
          <div className="dialog-body">
            <p>
              <strong>{referenceLabel(snapshot, resource, deleting.id)}</strong>
            </p>
            <p className="mono subtle">{deleting.id}</p>
            {resource === 'nodes' && (deleting as Node).status !== 'ONLINE' && (
              <p className="callout">{text.forceRemoveHint}</p>
            )}
            {actionError && (
              <p role="alert" className="form-error">
                {actionError}
              </p>
            )}
          </div>
          <div className="dialog-footer">
            <button className="button secondary" autoFocus disabled={busy} onClick={() => setDeleting(null)}>
              {text.cancel}
            </button>
            <button
              className="button destructive"
              disabled={busy}
              onClick={() =>
                void remove(resource, deleting.id).then((ok) => {
                  if (ok) setDeleting(null)
                  else setActionError(useConsole.getState().error)
                })
              }
            >
              {busy ? text.saving : text.remove}
            </button>
            {resource === 'nodes' && (deleting as Node).status !== 'ONLINE' && (
              <button
                className="button destructive"
                disabled={busy}
                onClick={() =>
                  void forceRemoveNode(deleting.id).then((ok) => {
                    if (ok) setDeleting(null)
                    else setActionError(useConsole.getState().error)
                  })
                }
              >
                {text.forceRemove}
              </button>
            )}
          </div>
        </Modal>
      )}
      {resetting && (
        <Modal
          title={`${text.resetNodeCredentials} · ${pageTitle('nodes')}`}
          description={text.confirmResetNodeCredentials}
          busy={busy}
          persistent
          onClose={() => setResetting(null)}
        >
          <div className="dialog-body">
            <p>
              <strong>{referenceLabel(snapshot, 'nodes', resetting.id)}</strong>
            </p>
            <p className="mono subtle">{resetting.id}</p>
            <p className="callout">{text.resetNodeCredentialsHint}</p>
            {actionError && (
              <p role="alert" className="form-error">
                {actionError}
              </p>
            )}
          </div>
          <div className="dialog-footer">
            <button className="button secondary" autoFocus disabled={busy} onClick={() => setResetting(null)}>
              {text.cancel}
            </button>
            <button
              className="button destructive"
              disabled={busy}
              onClick={() =>
                void resetNodeCredentials(resetting.id).then((ok) => {
                  if (ok) setResetting(null)
                  else setActionError(useConsole.getState().error)
                })
              }
            >
              {busy ? text.resettingNodeCredentials : text.resetNodeCredentialsAction}
            </button>
          </div>
        </Modal>
      )}
      {stateChange && (
        <Modal
          title={`${stateLabel(stateChange.status)} · ${referenceLabel(snapshot, 'channels', stateChange.id)}`}
          description={text.confirmState}
          busy={busy}
          persistent
          onClose={() => setStateChange(null)}
        >
          <div className="dialog-body">
            <p>
              <Badge
                value={String(
                  pathValue(snapshot.channels.find((item) => item.id === stateChange.id) ?? {}, 'status') ||
                    text.pending,
                )}
              />{' '}
              → <Badge value={stateChange.status} />
            </p>
            <p className="callout">
              {stateChange.status === 'START'
                ? text.stateStartHint
                : stateChange.status === 'PAUSE'
                  ? text.statePauseHint
                  : text.stateStopHint}
            </p>
            {actionError && (
              <p role="alert" className="form-error">
                {actionError}
              </p>
            )}
          </div>
          <div className="dialog-footer">
            <button className="button secondary" autoFocus disabled={busy} onClick={() => setStateChange(null)}>
              {text.cancel}
            </button>
            <button
              className={`button ${stateChange.status === 'STOP' ? 'destructive' : 'primary'}`}
              disabled={busy}
              onClick={() =>
                void changeState(stateChange.id, stateChange.status).then((ok) => {
                  if (ok) setStateChange(null)
                  else setActionError(useConsole.getState().error)
                })
              }
            >
              {busy ? text.saving : stateLabel(stateChange.status)}
            </button>
          </div>
        </Modal>
      )}
      {commandContext && (
        <CommandEditor
          node={commandContext.node}
          initialAction={commandContext.action}
          initialPipeline={commandContext.pipeline}
          initialSource={commandContext.source}
          onClose={() => setCommandContext(null)}
        />
      )}
    </>
  )
}
