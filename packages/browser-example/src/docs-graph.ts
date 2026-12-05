export type Rows = { columns: string[]; rows: unknown[][] }
export type Result = Rows & { path?: string[]; summary?: string; pathEdges?: number[] }
export function analyzeGraph(mode: string, { columns, rows }: Rows, start: string, end: string): Result {
  const from = columns.indexOf('origin'), to = columns.indexOf('destination')
  if (from < 0 || to < 0) throw new Error('The query must return origin and destination columns.')
  const outgoing = new Map<string, string[]>(), incoming = new Map<string, string[]>()
  for (const row of rows) {
    for (const node of [row[from], row[to]]) {
      if (typeof node !== 'string') throw new Error('Edge endpoints must be text.')
      if (!outgoing.has(node)) { outgoing.set(node, []); incoming.set(node, []) }
    }
    outgoing.get(row[from] as string)!.push(row[to] as string)
    incoming.get(row[to] as string)!.push(row[from] as string)
  }
  const nodes = [...outgoing.keys()]
  if (mode === 'properties') return { columns: ['nodes', 'directed_edges'], rows: [[nodes.length, rows.length]] }
  if (mode === 'centrality') return {
    columns: ['node', 'in_degree', 'out_degree'],
    rows: nodes.map(node => [node, incoming.get(node)!.length, outgoing.get(node)!.length]),
  }
  if (mode === 'community') {
    const groups = [], seen = new Set()
    for (const node of nodes) {
      if (seen.has(node)) continue
      const members = [node]
      seen.add(node)
      for (const member of members) {
        for (const next of [...outgoing.get(member)!, ...incoming.get(member)!]) {
          if (!seen.has(next)) { seen.add(next); members.push(next) }
        }
      }
      groups.push([groups.length + 1, members.join(', ')])
    }
    return { columns: ['component', 'members'], rows: groups }
  }
  if (mode === 'cycles' || mode === 'topology') {
    // Kahn's algorithm consumes every edge of a DAG before the queue empties.
    const degree = new Map(nodes.map(node => [node, incoming.get(node)!.length]))
    const order = nodes.filter(node => degree.get(node) === 0)
    for (const node of order) {
      for (const next of outgoing.get(node)!) {
        degree.set(next, degree.get(next)! - 1)
        if (degree.get(next) === 0) order.push(next)
      }
    }
    const cyclic = order.length !== nodes.length
    if (mode === 'cycles') return { columns: ['has_cycle'], rows: [[cyclic]] }
    if (cyclic) throw new Error('A directed cycle prevents a topological ordering.')
    return { columns: ['position', 'node'], rows: order.map((node, i) => [i + 1, node]) }
  }
  if (mode !== 'bfs') throw new Error('Unknown graph operation.')
  if (!outgoing.has(start) || !outgoing.has(end)) throw new Error('Choose endpoints present in the returned edges.')
  const queue = [start], previous = new Map<string, string | null>([[start, null]])
  for (const node of queue) {
    if (previous.has(end)) break
    for (const next of outgoing.get(node)!) {
      if (!previous.has(next)) { previous.set(next, node); queue.push(next) }
    }
  }
  if (!previous.has(end)) throw new Error('No directed path connects these endpoints.')
  const path = []
  for (let node: string | null = end; node !== null; node = previous.get(node)!) path.push(node)
  path.reverse()
  return { columns: ['path', 'hops'], rows: [[path.join(' → '), path.length - 1]], path }
}
