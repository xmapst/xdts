import { useEffect, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { text } from '../i18n'
import { holdsPipeline, keyActions, canWrite, commandFeature } from '../model'
import type { Command, CommandAction, FullSyncCompletion, Node } from '../model'
import { accessible } from '../navigation'
import { referenceLabel } from '../schema'
import { useConsole } from '../store'
import { Badge, Modal } from './UI'
import { activeCommand } from '../operations'
import { useKeyMetadata, inspectPipeline } from '../inspection'
import { errorMessage } from '../api'
import { KeyFields } from './KeyFields'
import { pipelineRestartNodes } from '../selectors'
import { Database } from 'lucide-react'

// 保留源端键列顺序和原始行号，便于定位输入错误。
function parseKeys(columns: string[], valuesText: string) {
  const rows = valuesText
    .split(/\r?\n/)
    .map((line, index) => ({ line: index + 1, text: line.trim() }))
    .filter((row) => row.text !== '')
    .map((row) => ({
      line: row.line,
      values: columns.length === 1 ? [row.text] : row.text.split(',').map((value) => value.trim()),
    }))
  return { columns, rows }
}

export function CommandEditor({
  node: defaultNode,
  initialAction = 'restart',
  initialPipeline = '',
  initialSource = '',
  onClose,
}: {
  node: Node
  initialAction?: CommandAction
  initialPipeline?: string
  initialSource?: string
  onClose: () => void
}) {
  const [reviewing, setReviewing] = useState(false)
  const [reviewedFullSyncCompletion, setReviewedFullSyncCompletion] = useState<FullSyncCompletion>()
  const [action, setAction] = useState<CommandAction>(initialAction)
  const [pipeline, setPipeline] = useState(initialPipeline)
  const [fullSyncCompletion, setFullSyncCompletion] = useState<FullSyncCompletion>('KEEP_PAUSED')
  const [source, setSource] = useState(initialSource)
  const scoped = !!(initialPipeline || initialSource)
  const [positionMode, setPositionMode] = useState<'latest' | 'gtid' | 'binlog'>('latest')
  const [file, setFile] = useState('')
  const [offset, setOffset] = useState('4')
  const [gtid, setGTID] = useState('')
  const [readState, setReadState] = useState<'idle' | 'loading' | 'read'>('idle')
  const reading = useRef<AbortController | null>(null)
  useEffect(() => () => reading.current?.abort(), [])
  const [keyLines, setKeyLines] = useState('')
  const [error, setError] = useState('')
  const [testCommandID, setTestCommandID] = useState('')
  const user = useConsole((state) => state.user)
  const snapshot = useConsole((state) => state.snapshot)
  const selectedPipeline = snapshot.pipelines.find((item) => item.id === pipeline)
  const restartNodes = initialAction === 'restart' && initialPipeline && selectedPipeline
    ? pipelineRestartNodes(snapshot, selectedPipeline)
    : undefined
  const [restartNodeID, setRestartNodeID] = useState(restartNodes?.length === 1 ? defaultNode.id : '')
  const restartNode = restartNodes?.find(({ node }) => node.id === restartNodeID)
  const node = restartNode?.node ?? defaultNode
  const busy = useConsole((state) => state.busy)
  const command = useConsole((state) => state.command)
  const navigate = useConsole((state) => state.navigate)
  const canReadCommands = !!user && accessible('commands', user.role, snapshot.roles)
  const testResult = snapshot.commands.find((item) => item.id === testCommandID)
  const testPending = canReadCommands && !!testCommandID && (!testResult || activeCommand(testResult))
  const sourceAction = action === 'test-source' || action.startsWith('list-')
  const ownedSources = snapshot.sources.filter((item) => item.node_id === node.id)
  const fullSyncAction = action === 'full-sync'
  const keyAction = keyActions.includes(action)
  const [revision] = useState(snapshot.revision)
  const stale = revision !== snapshot.revision
  const lookup = useKeyMetadata(node.id, keyAction && !stale ? pipeline : '', revision)
  const parsedKeys = keyAction
    ? parseKeys(
        lookup.columns.map((c) => c.name),
        keyLines,
      )
    : undefined
  const [manualSchema, setNamespace] = useState(''),
    [manualTable, setTable] = useState('')
  const namespace = keyAction ? lookup.schema : manualSchema
  const table = keyAction ? lookup.table : manualTable
  const loadingPosition = readState === 'loading'
  function clearPosition() {
    reading.current?.abort()
    setReadState('idle')
    setFile('')
    setOffset('4')
    setGTID('')
    setError('')
  }
  function resetInputs() {
    clearPosition()
    setPositionMode('latest')
    setTestCommandID('')
    setKeyLines('')
    setFullSyncCompletion('KEEP_PAUSED')
    lookup.select({ schema: '', table: '' })
  }
  async function readPosition() {
    clearPosition()
    const controller = new AbortController()
    reading.current = controller
    setReadState('loading')
    setError('')
    try {
      const result = await inspectPipeline(
        { node: node.id, pipeline, revision, action: 'read-position' },
        AbortSignal.any([controller.signal, AbortSignal.timeout(25000)]),
      )
      if (controller.signal.aborted) return
      const pos = result.position
      if (!pos?.file && !pos?.gtid) throw new Error('源库未返回可用位点。')
      setFile(pos.file ?? '')
      setOffset(String(pos.offset ?? 4))
      setGTID(pos.gtid ?? '')
      setReadState('read')
    } catch (e) {
      if (controller.signal.aborted) return
      setReadState('idle')
      setError(errorMessage(e))
    }
  }
  const deletePositionAction = action === 'delete-position'
  const channel = snapshot.channels.find((item) => item.id === selectedPipeline?.channel_id)
  const system = snapshot.nodes.find((item) => item.id === node.id)?.system
  const boundedFullSync = fullSyncAction && !!selectedPipeline && !!system?.capabilities?.includes('bounded-full-sync')
  const completionForCommand = boundedFullSync ? fullSyncCompletion : undefined
  const missingFullSyncServerID = boundedFullSync && !selectedPipeline?.parameters.server_id
  const autoStartReason = !canWrite(user, 'channels', snapshot.roles)
    ? text.fullSyncAutoPermission
    : !channel || snapshot.pipelines.some((item) => item.channel_id === channel.id && item.id !== pipeline)
      ? text.fullSyncAutoExclusive
      : ''
  const fullSyncHint = selectedPipeline
    ? `${text.fullSyncHint} ${boundedFullSync ? text.fullSyncBoundedHint : text.fullSyncLegacyHint}`
    : text.fullSyncHint
  const pipelineNodes = selectedPipeline
    ? [
        ...(selectedPipeline.select_nodes ?? []),
        ...(selectedPipeline.extract_nodes ?? []),
        ...(selectedPipeline.load_nodes ?? []),
      ]
    : []
  const activeCommands = snapshot.commands.filter((item) =>
    ['PENDING', 'RUNNING', 'SENT'].includes(item.status.toUpperCase()),
  )
  const onPipeline = (item: Command) =>
    item.pipeline_id === pipeline ||
    (action === 'restart' &&
      !pipeline &&
      snapshot.pipelines.some(
        (candidate) =>
          candidate.id === item.pipeline_id &&
          [
            ...(candidate.select_nodes ?? []),
            ...(candidate.extract_nodes ?? []),
            ...(candidate.load_nodes ?? []),
          ].includes(node.id),
      ))
  const activeFullSync = activeCommands.find((item) => item.action === 'full-sync' && onPipeline(item))
  const activeHolding = activeCommands.find((item) => holdsPipeline(item.action) && onPipeline(item))
  const pendingPipelineCommand = activeCommands.some(
    (item) =>
      ((holdsPipeline(item.action) || ['reset-position', 'delete-position', 'restart'].includes(item.action)) &&
        item.pipeline_id === pipeline) ||
      (item.action === 'restart' && !item.pipeline_id && pipelineNodes.includes(item.node_id)),
  )
  function blockReason() {
    if (!canWrite(user, commandFeature(action), snapshot.roles)) return '当前账号没有执行此操作的权限。'
    if (stale && (keyAction || deletePositionAction || action === 'reset-position'))
      return '管道配置已更新，请关闭后重新打开，核对执行范围。'
    if (sourceAction) {
      if (!node.enabled || !ownedSources.length) return text.ownershipMissing
      if (source && !ownedSources.some((item) => item.id === source)) return text.ownerMismatch
      return ''
    }
    if (pipeline && !selectedPipeline) return '所选管道已不存在，请重新选择。'
    if (restartNodes && !restartNodes.length) return '该管道没有已启用的执行节点。'
    if (restartNodes && !restartNode && reviewing) return '执行节点已变化，请返回重新选择。'
    if (action === 'cancel-full-sync') return activeFullSync ? '' : text.cancelFullSyncNone
    if (activeHolding) return text.fullSyncBusy
    if (action === 'reset-position' && channel?.status === 'START')
      return '请先暂停或停止所属通道，等节点处理完在途批次后再重置位点。'
    if (deletePositionAction && selectedPipeline && channel?.status !== 'STOP') return text.deletePositionStop
    if (fullSyncAction) {
      if (channel?.status === 'START') return text.fullSyncPause
      if (selectedPipeline && selectedPipeline.parameters.conflict_policy !== 'UPSERT')
        return '全量同步要求使用 UPSERT 写入策略。'
      if (missingFullSyncServerID) return text.fullSyncServerID
      if (pendingPipelineCommand) return text.fullSyncPending
      if (reviewing && reviewedFullSyncCompletion !== completionForCommand) return text.fullSyncCompletionChanged
      if (fullSyncCompletion === 'START_INCREMENTAL') {
        if (!boundedFullSync) return text.fullSyncCompletionChanged
        if (autoStartReason) return autoStartReason
      }
    }
    if (keyAction && pendingPipelineCommand) return text.keyPending
    if (action === 'sync-keys' && selectedPipeline && selectedPipeline.parameters.conflict_policy !== 'UPSERT')
      return text.keySyncUpsert
    return ''
  }
  const blockedReason = blockReason()
  const risky =
    action === 'restart' ||
    action === 'cancel-full-sync' ||
    action === 'reset-position' ||
    action === 'delete-position' ||
    fullSyncAction ||
    keyAction
  const waiting =
    loadingPosition || testPending ||
    (!!restartNodes && !restartNode) ||
    (action === 'reset-position' && positionMode === 'latest' && readState !== 'read') ||
    (keyAction && (!lookup.target || !lookup.columns.length || !!lookup.error || !!lookup.loading))
  const options: { value: CommandAction; label: string }[] = [
    { value: 'test-source', label: text.testSource },
    { value: 'full-sync', label: text.fullSync },
    { value: 'sync-keys', label: text.syncKeys },
    { value: 'delete-keys', label: text.deleteKeys },
    { value: 'cancel-full-sync', label: text.cancelFullSync },
    { value: 'reset-position', label: text.resetPosition },
    { value: 'delete-position', label: text.deletePosition },
    { value: 'restart', label: text.restart },
    { value: 'list-databases', label: text.databases },
    { value: 'list-tables', label: text.tables },
    { value: 'list-columns', label: text.columnList },
  ]
  const actionLabel = options.find((option) => option.value === action)?.label
  const scopeName = sourceAction
    ? referenceLabel(snapshot, 'sources', source)
    : referenceLabel(snapshot, 'pipelines', pipeline)
  async function submit(event: FormEvent) {
    event.preventDefault()
    if (waiting || busy) return
    if (blockedReason) {
      setError(blockedReason)
      return
    }
    const numericOffset = Number(offset)
    if (
      action === 'reset-position' &&
      file.trim() &&
      (!Number.isInteger(numericOffset) || numericOffset < 4 || numericOffset > 4294967295)
    ) {
      setError(text.invalidNumber)
      return
    }
    if (action === 'reset-position' && !file.trim() && !gtid.trim()) {
      setError('请指定 Binlog 文件和偏移量，或填写 GTID。需要从最新位置开始时，可点击「读取源库最新位点」。')
      return
    }
    if (parsedKeys) {
      const lowered = parsedKeys.columns.map((column) => column.toLowerCase())
      if (parsedKeys.columns.length > 8 || new Set(lowered).size !== lowered.length || lowered.length === 0) {
        setError(text.keyColumnsRequired)
        return
      }
      if (parsedKeys.rows.length < 1 || parsedKeys.rows.length > 1000) {
        setError(text.keyValuesRequired)
        return
      }
      const seen = new Set<string>()
      const encoder = new TextEncoder()
      let bytes = encoder.encode(parsedKeys.columns.join('')).length
      for (const row of parsedKeys.rows) {
        const id = JSON.stringify(row.values)
        if (seen.has(id)) {
          setError('第 ' + row.line + ' 行与前面的主键重复。')
          return
        }
        seen.add(id)
        for (const value of row.values) {
          const size = encoder.encode(value).length
          if (size > 256 || Array.from(value).some((c) => c.charCodeAt(0) < 32 || c.charCodeAt(0) === 127)) {
            setError('第 ' + row.line + ' 行的键值包含控制字符或超过 256 字节。')
            return
          }
          bytes += size
        }
      }
      if (bytes > 32768) {
        setError('键列与键值总计不能超过 32 KiB，请分批执行。')
        return
      }
      const wrong = parsedKeys.rows.find(
        (row) => row.values.length !== parsedKeys.columns.length || row.values.some((value) => value === ''),
      )
      if (wrong) {
        setError(`${text.keyLineMismatch}${wrong.line}`)
        return
      }
    }
    if (risky && !reviewing) {
      setError('')
      setReviewedFullSyncCompletion(completionForCommand)
      setReviewing(true)
      return
    }
    const commandID = await command(
      node.id,
      {
        action,
        pipeline_id: sourceAction ? '' : pipeline,
        source_id: sourceAction ? source : '',
        ...(completionForCommand ? { full_sync_completion: completionForCommand } : {}),
        ...(action === 'list-tables' || action === 'list-columns' ? { schema: namespace } : {}),
        ...(action === 'list-columns' ? { table } : {}),
        ...(parsedKeys
          ? {
              schema: namespace,
              table,
              key_columns: parsedKeys.columns,
              keys: parsedKeys.rows.map((row) => ({ values: row.values })),
            }
          : {}),
        ...(action === 'reset-position'
          ? { position: { file: file.trim(), offset: file.trim() ? numericOffset : 0, gtid: gtid.trim() } }
          : {}),
      },
      action === 'test-source',
    )
    if (!commandID) setError(useConsole.getState().error)
    else if (action === 'test-source') setTestCommandID(commandID)
    else onClose()
  }
  if (reviewing)
    return (
      <Modal
        key="review"
        title={'确认' + actionLabel}
        description="提交后立即下发命令，请核对执行范围。"
        onClose={() => {
          setReviewing(false)
          setError('')
        }}
        busy={busy}
        persistent
      >
        <form onSubmit={(event) => void submit(event)}>
          <div className="dialog-body">
            <dl className="confirmation">
              <div>
                <dt>执行节点</dt>
                <dd>{node.name}{restartNode && `（${restartNode.stages.join('、')}）`}</dd>
              </div>
              <div>
                <dt>管道</dt>
                <dd>{pipeline ? referenceLabel(snapshot, 'pipelines', pipeline) : '该节点上的全部管道'}</dd>
              </div>
              {selectedPipeline && (
                <div>
                  <dt>同步方向</dt>
                  <dd>
                    {referenceLabel(snapshot, 'sources', selectedPipeline.source_id ?? '')} →{' '}
                    {referenceLabel(snapshot, 'sources', selectedPipeline.target_id ?? '')}
                  </dd>
                </div>
              )}
              {fullSyncAction && (
                <div>
                  <dt>{text.fullSyncCompletion}</dt>
                  <dd>{text.fullSyncCompletionOptions[reviewedFullSyncCompletion ?? 'KEEP_PAUSED']}</dd>
                </div>
              )}
              {parsedKeys && (
                <div>
                  <dt>{action === 'delete-keys' ? '仅删除目标表' : '同步范围'}</dt>
                  <dd className="wrap">
                    {namespace}.{table} → {lookup.target?.schema}.{lookup.target?.name}
                    <br />
                    {parsedKeys.columns.join(', ')} · {parsedKeys.rows.length} 组主键
                  </dd>
                </div>
              )}
              {action === 'reset-position' && (
                <div>
                  <dt>固定起点</dt>
                  <dd className="mono wrap">
                    {file.trim() && file.trim() + ':' + offset} {gtid.trim()}
                  </dd>
                </div>
              )}
              {deletePositionAction && (
                <div>
                  <dt>下次启动</dt>
                  <dd>从启动时的源库最新位点开始</dd>
                </div>
              )}
            </dl>
            <p className="form-error">
              {action === 'delete-keys'
                ? '只删除目标表中指定键对应的行。源表保留，后续增量可能重新写入这些行。'
                : deletePositionAction
                  ? text.deletePositionHint
                  : fullSyncAction
                    ? fullSyncHint
                    : action === 'restart'
                      ? '重启期间，所选范围内的同步任务会短暂中断。'
                      : action === 'reset-position'
                        ? readState === 'read'
                          ? '将跳过该位点之前尚未同步的变更。读取之后的新写入会在恢复时继续同步。'
                          : '向前调整会跳过变更，向后调整会重新消费已有数据。'
                        : action === 'cancel-full-sync'
                          ? '取消后，已写入目标库的数据将保留。'
                          : '将用源表当前行覆盖目标表中相同键的行。源表中缺失的键不会从目标表删除。'}
            </p>
            {(blockedReason || error) && (
              <p role="alert" className="form-error">
                {blockedReason || error}
              </p>
            )}
          </div>
          <div className="dialog-footer">
            <button
              className="button secondary"
              type="button"
              autoFocus
              disabled={busy}
              onClick={() => {
                setReviewing(false)
                setError('')
              }}
            >
              返回修改
            </button>
            <button
              className={`button ${['delete-position', 'delete-keys', 'reset-position', 'cancel-full-sync'].includes(action) ? 'destructive' : 'primary'}`}
              type="submit"
              disabled={busy || !!blockedReason || waiting}
            >
              {busy ? text.saving : '确认' + actionLabel}
            </button>
          </div>
        </form>
      </Modal>
    )
  return (
    <Modal
      title={scoped ? actionLabel ?? text.execute : `${text.execute} · ${node.name}`}
      description={scoped ? scopeName : text.commandHint}
      onClose={onClose}
      busy={busy}
      persistent
    >
      <form onSubmit={(event) => void submit(event)}>
        <div className="dialog-body form-grid">
          {!scoped && <div className="form-field full-width">
            <label htmlFor="command-action">{text.commandAction}</label>
            <select
              id="command-action"
              value={action}
              disabled={busy}
              onChange={(event) => {
                resetInputs()
                setAction(event.target.value as CommandAction)
              }}
            >
              {options
                .filter((option) => canWrite(user, commandFeature(option.value), snapshot.roles))
                .map((option) => (
                  <option key={option.value} value={option.value}>
                    {option.label}
                  </option>
                ))}
            </select>
          </div>}
          {!scoped && (sourceAction ? (
            <div className="form-field full-width">
              <label htmlFor="command-source">{text.source}</label>
              <select
                id="command-source"
                value={source}
                required
                disabled={busy}
                onChange={(event) => { setSource(event.target.value); setTestCommandID(''); setError('') }}
              >
                <option value="">—</option>
                {ownedSources.map((item) => (
                  <option key={item.id} value={item.id}>
                    {referenceLabel(snapshot, 'sources', item.id)}
                  </option>
                ))}
              </select>
              <small>{text.sourceExecutionNode}</small>
            </div>
          ) : (
            <div className="form-field full-width">
              <label htmlFor="command-pipeline">{text.pipeline}</label>
              <select
                id="command-pipeline"
                value={pipeline}
                required={action !== 'restart'}
                disabled={busy}
                onChange={(event) => {
                  resetInputs()
                  setPipeline(event.target.value)
                }}
              >
                <option value="">{action === 'restart' ? text.all : '—'}</option>
                {snapshot.pipelines
                  .filter((item) =>
                    (action === 'restart'
                      ? [...(item.select_nodes ?? []), ...(item.extract_nodes ?? []), ...(item.load_nodes ?? [])]
                      : (item.select_nodes ?? [])
                    ).includes(node.id),
                  )
                  .map((item) => (
                    <option key={item.id} value={item.id}>
                      {referenceLabel(snapshot, 'pipelines', item.id)}
                    </option>
                  ))}
              </select>
            </div>
          ))}
          {scoped && selectedPipeline && (
            <div className="callout full-width wrap">
              {referenceLabel(snapshot, 'sources', selectedPipeline.source_id ?? '')} → {referenceLabel(snapshot, 'sources', selectedPipeline.target_id ?? '')}
            </div>
          )}
          {restartNodes && restartNodes.length > 0 && (restartNodes.length > 1 || !restartNode) && (
            <div className="form-field full-width">
              <label htmlFor="command-restart-node">执行节点</label>
              <select
                id="command-restart-node"
                value={restartNode?.node.id ?? ''}
                required
                disabled={busy}
                onChange={(event) => { setRestartNodeID(event.target.value); setError('') }}
              >
                <option value="">{text.singleNodeRequired}</option>
                {restartNodes.map(({ node, stages }) => (
                  <option key={node.id} value={node.id}>{node.name}（{stages.join('、')}）</option>
                ))}
              </select>
            </div>
          )}
          {action === 'test-source' && testCommandID && (
            <div className="callout full-width wrap" aria-live="polite">
              {!canReadCommands ? '测试已提交。查看结果需要命令记录的读取权限。' : testPending ? '正在等待节点返回连接测试结果。' : testResult && (
                <>
                  <Badge value={testResult.status} />
                  <p>{testResult.message || (testResult.status === 'SUCCEEDED' ? '已连接到 MySQL。' : '连接测试未成功。')}</p>
                </>
              )}
              {canReadCommands && (
                <button className="text-link small" type="button" onClick={() => { onClose(); navigate('commands', node.id) }}>
                  {text.viewCommands}
                </button>
              )}
            </div>
          )}
          {(action === 'list-tables' || action === 'list-columns') && (
            <div className="form-field">
              <label htmlFor="command-namespace">{text.namespace}</label>
              <input
                id="command-namespace"
                required
                value={namespace}
                onChange={(event) => setNamespace(event.target.value)}
              />
            </div>
          )}
          {action === 'list-columns' && (
            <div className="form-field">
              <label htmlFor="command-table">{text.tableName}</label>
              <input id="command-table" required value={table} onChange={(event) => setTable(event.target.value)} />
            </div>
          )}
          {keyAction && pipeline && (
            <KeyFields
              meta={lookup}
              busy={busy}
              lines={keyLines}
              onLines={(lines) => {
                setKeyLines(lines)
                setError('')
              }}
            />
          )}
          {keyAction && (
            <details className="callout full-width">
              <summary>{action === 'sync-keys' ? '同步规则和运行条件' : '仅删除目标行 · 查看运行条件'}</summary>
              {action === 'sync-keys' ? text.syncKeysHint : text.deleteKeysHint}
            </details>
          )}
          {fullSyncAction && (
            <>
              {((boundedFullSync && !autoStartReason) || fullSyncCompletion === 'START_INCREMENTAL') && (
                <div className="form-field full-width">
                  <label htmlFor="command-full-sync-completion">{text.fullSyncCompletion}</label>
                  <select
                    id="command-full-sync-completion"
                    value={fullSyncCompletion}
                    disabled={busy || missingFullSyncServerID}
                    aria-describedby={autoStartReason ? 'command-full-sync-completion-hint' : undefined}
                    onChange={(event) => {
                      setFullSyncCompletion(event.target.value as FullSyncCompletion)
                      setError('')
                    }}
                  >
                    <option value="KEEP_PAUSED">{text.fullSyncCompletionOptions.KEEP_PAUSED}</option>
                    <option value="START_INCREMENTAL" disabled={!boundedFullSync || !!autoStartReason}>
                      {text.fullSyncCompletionOptions.START_INCREMENTAL}
                    </option>
                  </select>
                  {autoStartReason && <small id="command-full-sync-completion-hint">{autoStartReason}</small>}
                </div>
              )}
              <p className="callout full-width">
                请先在目标库建好映射表。全量会写入源端现有数据，目标库中额外的行会保留。
                {(!(boundedFullSync && !autoStartReason) && fullSyncCompletion !== 'START_INCREMENTAL') && ' 全量结束后可手动启动增量同步。'}
              </p>
            </>
          )}
          {action === 'reset-position' && (
            <>
              <div className="form-field full-width">
                <label htmlFor="command-position-mode">新的增量起点</label>
                <select id="command-position-mode" value={positionMode} disabled={busy || loadingPosition} onChange={(event) => {
                  clearPosition()
                  setPositionMode(event.target.value as typeof positionMode)
                }}>
                  <option value="latest">源库当前位点</option>
                  <option value="gtid">手动填写 GTID</option>
                  <option value="binlog">手动填写 Binlog 文件和偏移量</option>
                </select>
              </div>
              {positionMode === 'latest' && (
                <div className="callout full-width">
                  <p aria-live="polite">{readState === 'read'
                    ? (gtid ? '已读取 GTID。可在确认页核对完整位点。' : '已读取位点 ' + file + ':' + offset + '。')
                    : '先读取当前位点，再确认从这个位置恢复。'}</p>
                  <button
                    type="button"
                    className="button secondary small"
                    onClick={() => void readPosition()}
                    disabled={busy || !pipeline || loadingPosition || !!blockedReason}
                  >
                    <Database size={14} />
                    {loadingPosition ? '正在读取…' : readState === 'read' ? '重新读取' : '读取源库最新位点'}
                  </button>
                </div>
              )}
              {positionMode === 'binlog' && (
                <>
                  <div className="form-field">
                    <label htmlFor="command-file">{text.binlogFile}</label>
                    <input id="command-file" required value={file} disabled={busy} onChange={(event) => {
                      setError('')
                      setFile(event.target.value)
                    }} />
                  </div>
                  <div className="form-field">
                    <label htmlFor="command-offset">{text.binlogOffset}</label>
                    <input id="command-offset" required type="number" min={4} max={4294967295} value={offset} disabled={busy} onChange={(event) => {
                      setError('')
                      setOffset(event.target.value)
                    }} />
                  </div>
                </>
              )}
              {positionMode === 'gtid' && (
                <div className="form-field full-width">
                  <label htmlFor="command-gtid">{text.gtid}</label>
                  <textarea rows={3} className="mono" id="command-gtid" required value={gtid} disabled={busy} onChange={(event) => {
                    setError('')
                    setGTID(event.target.value)
                  }} />
                </div>
              )}
            </>
          )}
          {deletePositionAction && <p className="callout full-width">{text.deletePositionHint}</p>}
          {risky && !blockedReason && !scoped && (
            <p className="callout full-width" role="note">
              <strong>{text.commandSummary}</strong>：{options.find((option) => option.value === action)?.label} ·{' '}
              {node.name}
              {pipeline ? ` · ${referenceLabel(snapshot, 'pipelines', pipeline)}` : ''}
              {parsedKeys && table ? ` · ${namespace}.${table} · ${parsedKeys.rows.length}${text.keysUnit}` : ''}
            </p>
          )}
          {(blockedReason || error) && (
            <p role="alert" className="form-error full-width">
              {blockedReason || error}
            </p>
          )}
        </div>
        <div className="dialog-footer">
          <button className="button secondary" type="button" disabled={busy} onClick={onClose}>
            {text.cancel}
          </button>
          <button className="button primary" type="submit" disabled={busy || !!blockedReason || waiting}>
            {busy ? text.saving
              : risky ? '核对' + actionLabel
                : action === 'test-source' ? (testPending ? '测试中…' : testCommandID ? '重新测试' : '测试连接') : text.execute}
          </button>
        </div>
      </form>
    </Modal>
  )
}
