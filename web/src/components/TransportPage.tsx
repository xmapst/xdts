import { useEffect, useState } from 'react'
import { useConsole } from '../store'
import { PageTabs } from './PageTabs'
import { NodeLinks } from './NodeLinks'
import { useRelay } from '../stores/relayStore'
import type { Route } from '../stores/relayStore'
import { useVisibleInterval } from '../useVisibleInterval'
import { formatDate, formatNumber } from '../format'
import { text } from '../i18n'
import { FilterSelect, ResetFilters, SearchField } from './Filters'
import { PagedTable } from './Telemetry'
import { Badge, Modal, TableValue } from './UI'
import type { TableColumn } from './UI'

function discoveryLabel(route: Route) {
  return route.lan ? '局域网' : route.global ? '全局发现' : '授权目录'
}

export function TransportPage() {
  const routes = useConsole((s) => s.view === 'manager')
  const snapshot = useConsole((s) => s.snapshot)
  const navigate = useConsole((s) => s.navigate)
  const [help, setHelp] = useState(false)
  const [mode, setMode] = useState('')
  const [search, setSearch] = useState('')
  const [selected, setSelected] = useState('')
  const { data, at, error, refresh, clear } = useRelay()
  useEffect(() => {
    void refresh()
    return clear
  }, [refresh, clear])
  useVisibleInterval(() => void refresh(), 5000, true)
  const term = search.trim().toLowerCase()
  const names = new Map(snapshot.nodes.map(({ id, name }) => [id, name]))
  const label = (id: string) => names.get(id) ?? (id === data?.peer_id ? '管理端' : id)
  const allRoutes = data?.routes ?? []
  const rows = allRoutes
    .filter(
      (route) =>
        (!mode || mode === route.mode) &&
        [
          route.peer_id,
          label(route.peer_id),
          route.device_id,
          route.via && label(route.via),
          discoveryLabel(route),
        ].some((value) => value?.toLowerCase().includes(term)),
    )
    .toSorted((left, right) => Number(right.mode === 'offline') - Number(left.mode === 'offline'))
  const detail = allRoutes.find((route) => route.peer_id === selected)
  const columns: TableColumn<Route>[] = [
    {
      title: '对端节点',
      render: (route) => (
        <button className="text-link" title={route.peer_id} onClick={() => setSelected(route.peer_id)}>
          <span className="diagnostic-peer-name">{label(route.peer_id)}</span>
        </button>
      ),
    },
    { title: '连接方式', render: (route) => <Badge value={route.mode} /> },
    {
      title: 'Device ID',
      render: (route) =>
        route.device_id ? (
          <TableValue
            title="Device ID"
            description={label(route.peer_id)}
            value={route.device_id}
            preview={route.device_id.length > 10 ? `${route.device_id.slice(0, 10)}…` : route.device_id}
          />
        ) : (
          '—'
        ),
    },
    {
      title: '中继节点',
      render: (route) =>
        route.via ? (
          <span className="diagnostic-peer-name" title={route.via}>
            {label(route.via)}
          </span>
        ) : (
          '—'
        ),
    },
    { title: '活跃数据流', render: (route) => formatNumber(route.streams) },
    {
      title: text.details,
      render: (route) => (
        <button className="text-link small" onClick={() => setSelected(route.peer_id)}>
          连接详情
        </button>
      ),
    },
  ]
  return (
    <>
      {error && (
        <section className="panel diagnostic-transport-error">
          <p role="alert">{data ? '连接状态更新失败，当前显示上次读取的数据。' : '暂时无法读取连接状态。'}</p>
          <p className="subtle wrap">{error}</p>
          <button className="button secondary small" onClick={() => void refresh()}>
            {text.retry}
          </button>
        </section>
      )}
      <div className="peer-guide">
        <p>节点默认优先直连，连不上时自动尝试中继。可在节点管理中指定专用中继。</p>
        <button className="text-link" onClick={() => setHelp(true)}>
          如何使用中继
        </button>
      </div>
      <PageTabs
        standalone
        page="transport"
        label="网络视图"
        value={routes ? 'manager' : 'links'}
        tabs={[
          ['links', '节点间连接'],
          ['manager', '管理端连接'],
        ]}
      >
        {data ? (
          routes ? (
            <>
              <section className="panel transport-routes diagnostic-routes">
                <div className="panel-heading">
                  <h2>管理端看到的对端</h2>
                  <time dateTime={at} className="muted text-xs">
                    {text.updated} {formatDate(at)}
                  </time>
                </div>
                <div className="table-toolbar">
                  <SearchField
                    label="搜索设备"
                    placeholder="搜索节点名称、Device ID 或中继"
                    value={search}
                    onChange={setSearch}
                  />
                  <FilterSelect
                    label="连接方式"
                    value={mode}
                    onChange={setMode}
                    options={['direct', 'relay', 'offline'].map((value) => ({
                      value,
                      label: text.states[value.toUpperCase()]!,
                    }))}
                  />
                  <ResetFilters
                    active={!!(search || mode)}
                    onReset={() => {
                      setSearch('')
                      setMode('')
                    }}
                  />
                </div>
                <PagedTable
                  columns={columns}
                  rows={rows}
                  resetKey={JSON.stringify([mode, search])}
                  rowKey={(route) => route.peer_id}
                  emptyMessage={allRoutes.length ? '没有匹配的对端' : '管理端尚未发现对端'}
                  emptyDescription={
                    allRoutes.length ? '更改搜索条件或连接方式。' : '节点注册并连接到管理端后会出现在这里。'
                  }
                />
              </section>
              <details className="panel diagnostic-fold">
                <summary>管理端诊断</summary>
                <div className="transport-header">
                  <p>
                    <span className="mono wrap">{data.peer_id}</span> · Device ID{' '}
                    <span className="mono wrap">{data.device_id}</span>
                  </p>
                </div>
                <dl className="transport-counters">
                  <div>
                    <dt>中继会话 / 容量</dt>
                    <dd>
                      {data.relay.active} / {data.relay.capacity}
                    </dd>
                  </div>
                  <div>
                    <dt>节点目录</dt>
                    <dd>{data.directory_ready ? `版本 ${data.directory_version}` : '尚未就绪'}</dd>
                  </div>
                  <div>
                    <dt>连接失败次数</dt>
                    <dd>{formatNumber(data.failures)}</dd>
                  </div>
                  <div>
                    <dt>直连成功</dt>
                    <dd>{formatNumber(data.direct_dials)}</dd>
                  </div>
                  <div>
                    <dt>中继成功</dt>
                    <dd>{formatNumber(data.relay_dials)}</dd>
                  </div>
                  <div>
                    <dt>常驻设备</dt>
                    <dd>{formatNumber(data.relay.permanent)}</dd>
                  </div>
                  <div>
                    <dt>拒绝 / 未找到</dt>
                    <dd>
                      {data.relay.refused} / {data.relay.missing}
                    </dd>
                  </div>
                  <div>
                    <dt>转发数据流</dt>
                    <dd>{formatNumber(data.relayed_streams)}</dd>
                  </div>
                  <div>
                    <dt>转发字节</dt>
                    <dd>{formatNumber(data.relay.bytes)}</dd>
                  </div>
                </dl>
              </details>
            </>
          ) : (
            <NodeLinks reports={error ? [] : (data.node_reports ?? [])} manager={data.peer_id} />
          )
        ) : (
          !error && (
            <section className="panel">
              <p className="initial-loading" role="status">
                {text.connecting}
              </p>
            </section>
          )
        )}
      </PageTabs>
      {detail && (
        <Modal title="连接详情" description={label(detail.peer_id)} onClose={() => setSelected('')}>
          <div className="dialog-body">
            <dl className="entity-details">
              <div>
                <dt>对端标识</dt>
                <dd className="mono">{detail.peer_id}</dd>
              </div>
              <div>
                <dt>Device ID</dt>
                <dd className="mono">{detail.device_id || '—'}</dd>
              </div>
              <div>
                <dt>连接方式</dt>
                <dd>
                  <Badge value={detail.mode} />
                </dd>
              </div>
              <div>
                <dt>发现来源</dt>
                <dd>{discoveryLabel(detail)}</dd>
              </div>
              <div>
                <dt>中继节点</dt>
                <dd>{detail.via ? label(detail.via) : '—'}</dd>
              </div>
              <div>
                <dt>中继会话 / 容量</dt>
                <dd>
                  {detail.capacity
                    ? (detail.relay_only ? '专用中继 · ' : '') + detail.active + ' / ' + detail.capacity
                    : '—'}
                </dd>
              </div>
              <div>
                <dt>活跃数据流</dt>
                <dd>{formatNumber(detail.streams)}</dd>
              </div>
              <div>
                <dt>网络往返延迟</dt>
                <dd>{detail.mode === 'offline' ? '—' : `${formatNumber(detail.rtt_ms)} ms`}</dd>
              </div>
              <div>
                <dt>重试次数</dt>
                <dd>{formatNumber(detail.retries)}</dd>
              </div>
            </dl>
          </div>
        </Modal>
      )}
      {help && (
        <Modal
          drawer
          title="如何使用中继"
          description="中继负责转发加密字节，管道的源和目标保持不变。"
          onClose={() => setHelp(false)}
        >
          <div className="dialog-body relay-guide">
            <h3>1. 选择两端能访问的机器</h3>
            <p>
              数据节点和管理端可以兼任中继。需要专用中继时，为它单独创建一个节点，生成并解压部署包。跨网段时填写两端都能访问的固定地址，默认监听
              TCP 2088。
            </p>
            <h3>2. 启动专用中继</h3>
            <p>把相同版本的 xdts 放在解压目录，运行以下命令。设备会自动配对和生成身份，无需手工准备证书。</p>
            <pre className="mono">./xdts relay</pre>
            <p>保留部署目录。不要给专用中继绑定业务数据源或管道。</p>
            <h3>3. 为业务节点选路</h3>
            <p>
              在节点管理中编辑业务节点，展开高级设置，在网络选项里选择中继策略。选择「优先指定中继」或「仅用指定中继」时，勾选两端都能访问的专用中继。
            </p>
            <h3>4. 确认实际路径</h3>
            <p>
              在「节点间连接」查管道和经过的中继。「管理端连接」展示管理端自己的会话及其对端上报的中继负载。两页的连接方式可能不同。
            </p>
          </div>
          <div className="dialog-footer">
            <button type="button" className="button secondary" onClick={() => setHelp(false)}>
              知道了
            </button>
            <button type="button" className="button primary" onClick={() => navigate('nodes')}>
              前往节点管理
            </button>
          </div>
        </Modal>
      )}
    </>
  )
}
