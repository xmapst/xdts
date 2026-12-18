import { holdsPipeline } from './model'
import type { DataSource, Node, NodeStatus, Pipeline, Snapshot } from './model'

export function sourceOwnerNode(snapshot: Snapshot, source: DataSource | undefined): Node | undefined {
  return source?.node_id ? snapshot.nodes.find(node => node.id === source.node_id && node.enabled) : undefined
}

export function pipelineEndpointsEditable(snapshot: Snapshot, pipeline: Pipeline): boolean {
  if (!pipeline.source_id && !pipeline.target_id) return true
  return snapshot.channels.some(channel => channel.id === pipeline.channel_id && channel.status === 'STOP')
    && !pipeline.checkpoint_initialized
    && !(pipeline.parameters.position_epoch ?? 0) && !pipeline.parameters.start_position?.file && !pipeline.parameters.start_position?.gtid
    && !snapshot.commands.some(command => command.pipeline_id === pipeline.id && ['PENDING', 'SENT', 'RUNNING'].includes(command.status.toUpperCase()))
}

export function pipelineEndpointSources(snapshot: Snapshot, pipeline: Pipeline, side: 'source' | 'target'): DataSource[] {
  let sources = snapshot.sources.filter(source => !!sourceOwnerNode(snapshot, source) || source.id === (side === 'source' ? pipeline.source_id : pipeline.target_id))
  if (pipeline.source_id || pipeline.target_id) return sources
  const roles = side === 'source' ? pipeline.select_nodes : pipeline.load_nodes
  if (roles?.length === 1) sources = sources.filter(source => source.node_id === roles[0])
  return sources
}

export function sourceIdentityEditingLocked(snapshot: Snapshot, sourceID: string): boolean {
  return snapshot.pipelines.some(pipeline => (pipeline.source_id === sourceID || pipeline.target_id === sourceID)
      && (pipeline.checkpoint_initialized || (pipeline.parameters.position_epoch ?? 0) > 0 || !!pipeline.parameters.start_position?.file || !!pipeline.parameters.start_position?.gtid))
}

export function interpretationEditingBlocked(snapshot: Snapshot, identity: string): boolean {
  const pipelines = new Set(snapshot.pipelines.filter(pipeline => pipeline.source_id === identity || pipeline.target_id === identity).map(pipeline => pipeline.id))
  return snapshot.pipelines.some(pipeline => pipelines.has(pipeline.id) && snapshot.channels.some(channel => channel.id === pipeline.channel_id && channel.status !== 'STOP'))
    || snapshot.commands.some(command => pipelines.has(command.pipeline_id) && holdsPipeline(command.action) && ['PENDING', 'SENT', 'RUNNING'].includes(command.status.toUpperCase()))
}

export function pipelineSelectNode(snapshot: Snapshot, pipelineID: string): Node | undefined {
  const pipeline = snapshot.pipelines.find(item => item.id === pipelineID)
  if (pipeline?.select_nodes?.length !== 1) return undefined
  return snapshot.nodes.find(node => node.id === pipeline.select_nodes[0] && node.enabled)
}

export function pipelineRestartNodes(snapshot: Snapshot, pipeline: Pipeline): { node: Node; stages: string[] }[] {
  const assignments = [
    { nodes: pipeline.select_nodes, stage: '采集' },
    { nodes: pipeline.extract_nodes, stage: '抽取' },
    { nodes: pipeline.load_nodes, stage: '装载' },
  ]
  return snapshot.nodes.flatMap(node => {
    if (!node.enabled) return []
    const stages = assignments.filter(({ nodes }) => nodes?.includes(node.id)).map(({ stage }) => stage)
    return stages.length ? [{ node, stages }] : []
  })
}

export function observedSelector(snapshot: Snapshot, pipeline: Pipeline): NodeStatus | undefined {
  return snapshot.statuses.filter(status => status.pipeline_id === pipeline.id && status.stage === 'SELECT' && status.status === 'RUNNING' && (status.epoch ?? 0) === (pipeline.parameters.position_epoch ?? 0) && (pipeline.select_nodes ?? []).includes(status.node_id) && snapshot.nodes.some(node => node.id === status.node_id && node.enabled && node.status === 'ONLINE'))
    .reduce<NodeStatus | undefined>((highest, status) => !highest || (status.generation ?? 0) > (highest.generation ?? 0) || (status.generation ?? 0) === (highest.generation ?? 0) && status.at > highest.at ? status : highest, undefined)
}
