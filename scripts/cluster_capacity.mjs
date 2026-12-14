// Read-only sizing for full, equal-sized copies on distinct data nodes.
// node scripts/cluster_capacity.mjs --rf 3 --reserve 20 50 50 50 100
// node scripts/cluster_capacity.mjs --status-files node1.json node2.json node3.json
import { readFileSync, realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

// Removing the k largest nodes leaves at least rf - k copies on the rest.
// The tightest such bound is achievable with arbitrarily divisible ranges.
function ceiling(budgets, rf) {
  if (budgets.length < rf) return null;
  const sorted = [...budgets].sort((a, b) => a - b);
  let sum = 0;
  let limit = Infinity;
  for (const [i, bytes] of sorted.entries()) {
    sum += bytes;
    const copies = rf - (sorted.length - i - 1);
    if (copies > 0) limit = Math.min(limit, Math.floor(sum / copies));
  }
  return limit;
}

// One advisory pass for equal-size ranges. Keep owners fixed, only consider
// complete replica sets, and never propose two moves of the same range.
function mirrorPreview(topology, nodes, rf) {
  const peers = topology.peers.filter(p => !p.is_witness).map(p => p.node_id);
  const byId = new Map(nodes.map(node => [node.id, node]));
  if (byId.size !== nodes.length || peers.length !== nodes.length
      || peers.some(id => !id || !byId.has(id)) || new Set(peers).size !== peers.length) {
    throw Error('Supply a unique node_id=value for every data member, excluding witnesses');
  }
  for (const range of topology.ranges) {
    const holders = [range.owner_id, ...range.hot_mirror_replicas];
    if (holders.length !== rf || new Set(holders).size !== rf || holders.some(id => !byId.has(id))) {
      throw Error('Expected complete, distinct replica sets matching RF on known data nodes');
    }
    for (const id of holders) byId.get(id).copies++;
    for (const id of range.hot_mirror_replicas) byId.get(id).mirrorsLeft++;
  }
  const counts = () => Object.fromEntries(nodes.map(n => [n.id, n.copies]));
  const before = counts();
  const moves = [];
  const totalBudget = nodes.reduce((sum, n) => sum + n.budget, 0);
  const share = n => topology.ranges.length * rf * (n.budget / totalBudget);
  for (const range of topology.ranges) {
    const mirrors = range.hot_mirror_replicas.map(id => byId.get(id));
    for (const n of mirrors) n.mirrorsLeft--;
    // Avoid shuffling copies between already-full members while a new
    // member is catching up. Transfers to a full disk are never suggested.
    const targets = nodes.filter(n => n.free > 0 && n.copies < share(n)
      && n.id !== range.owner_id && !mirrors.includes(n));
    if (!mirrors.length || !targets.length) continue;
    // A transfer must strictly decrease the sum of copies² / byte budget.
    const removal = n => (2 * n.copies - 1) / n.budget;
    const addition = n => (2 * n.copies + 1) / n.budget;
    // Break a tie in favor of the source with fewer remaining chances
    // to shed a mirror. Owners cannot move in this preview.
    const from = mirrors.reduce((a, b) => {
      if (removal(a) === removal(b)) return a.mirrorsLeft <= b.mirrorsLeft ? a : b;
      return removal(a) > removal(b) ? a : b;
    });
    const to = targets.reduce((a, b) => addition(a) <= addition(b) ? a : b);
    if (from.copies <= share(from) || removal(from) <= addition(to)) continue;
    moves.push({ collection: range.collection, range_id: range.range_id, from: from.id, to: to.id });
    from.copies--;
    to.copies++;
  }
  return { before, after: counts(), moves };
}

export function capacity(volumes, rf, reserve, topology) {
  if (!Number.isSafeInteger(rf) || rf < 1) throw Error('RF must be a positive integer');
  if (!Number.isInteger(reserve) || reserve < 0 || reserve > 100) {
    throw Error('Reserve must be an integer percentage from 0 to 100');
  }
  if (!volumes.length) throw Error('Supply one volume per independent data node');
  let raw = 0;
  const nodes = volumes.map(({ node_id, volume_total_bytes: total, volume_available_bytes: available }) => {
    if (!Number.isSafeInteger(total) || total <= 0 || !Number.isSafeInteger(available)
        || available < 0 || available > total) {
      throw Error('Missing or invalid volume sample. Supply measured local storage only');
    }
    raw += total;
    if (!Number.isSafeInteger(raw)) throw Error('Total exceeds the safe integer range');
    const budget = Number(BigInt(total) * BigInt(100 - reserve) / 100n);
    return {
      id: node_id, budget, free: Math.max(0, available - (total - budget)),
      copies: 0, mirrorsLeft: 0,
    };
  });
  // Removing the largest budget leaves the least capacity for rebuilding.
  const budgets = nodes.map(n => n.budget).sort((a, b) => a - b);
  return {
    nodes: volumes.length, rf, reserve_percent: reserve, raw_bytes: raw,
    full_copy_ceiling_bytes: ceiling(budgets, rf),
    rebuild_ceiling_after_one_loss_bytes: ceiling(budgets.slice(0, -1), rf),
    additional_full_copy_ceiling_bytes: ceiling(nodes.map(n => n.free), rf),
    equal_range_preview: topology ? mirrorPreview(topology, nodes, rf) : undefined,
  };
}

if (process.argv[1] && fileURLToPath(import.meta.url) === realpathSync(process.argv[1])) {
  try {
    const { values, positionals } = parseArgs({
      options: {
        rf: { type: 'string', default: '3' },
        reserve: { type: 'string', default: '0' },
        'status-files': { type: 'boolean' },
        topology: { type: 'string' },
      },
      allowPositionals: true,
    });
    const readJson = path => JSON.parse(readFileSync(path, 'utf8'));
    const topology = values.topology ? readJson(values.topology) : undefined;
    const paths = new Set();
    const volumes = positionals.map(arg => {
      const sep = topology ? arg.indexOf('=') : -1;
      const node_id = sep < 0 ? undefined : arg.slice(0, sep);
      const value = arg.slice(sep + 1);
      if (values['status-files']) {
        const path = realpathSync(value);
        if (paths.has(path)) throw Error('Duplicate status file');
        paths.add(path);
        return { ...readJson(path).storage, node_id };
      }
      const bytes = Number(value) * 1e9;
      return { node_id, volume_total_bytes: bytes, volume_available_bytes: bytes };
    });
    const plan = capacity(volumes, Number(values.rf), Number(values.reserve), topology);
    if (values['status-files'] && volumes.length > 1) {
      console.warn('Assuming independent volumes. Count shared disk space only once across databases.');
    }
    console.log(JSON.stringify(plan, null, 2));
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
