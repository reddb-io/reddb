import assert from 'node:assert/strict';
import test from 'node:test';
import { capacity } from '../../scripts/bench/cluster_capacity.mjs';
const volume = (total, free = total) => ({
  volume_total_bytes: total, volume_available_bytes: free,
});
const gb = 1_000_000_000;
test('add a fourth node, then grow its disk and the remaining disks', () => {
  for (const [sizes, full, rebuild] of [
    [[50, 50, 50], 50 * gb, null],
    [[50, 50, 50, 50], 66_666_666_666, 50 * gb],
    [[100, 50, 50, 50], 75 * gb, 50 * gb],
    [[100, 100, 50, 50], 100 * gb, 50 * gb],
    [[100, 100, 100, 50], 116_666_666_666, 50 * gb],
    [[100, 100, 100, 100], 133_333_333_333, 100 * gb],
  ]) {
    const plan = capacity(sizes.map(size => volume(size * gb)), 3, 0);
    assert.equal(plan.full_copy_ceiling_bytes, full);
    assert.equal(plan.rebuild_ceiling_after_one_loss_bytes, rebuild);
  }
});
test('subtract the per-volume reserve from available space without counting existing files twice', () => {
  const plan = capacity([volume(50, 9), volume(50, 20), volume(50, 20), volume(50, 20)], 3, 20);
  assert.equal(plan.full_copy_ceiling_bytes, 53);
  assert.equal(plan.rebuild_ceiling_after_one_loss_bytes, 40);
  assert.equal(plan.additional_full_copy_ceiling_bytes, 10);
  assert.equal(capacity([volume(30, 0)], 1, 0).additional_full_copy_ceiling_bytes, 0);
});
test('unknown storage and invalid assumptions never silently increase capacity', () => {
  assert.throws(() => capacity([volume(50, { available: false })], 1, 0));
  assert.throws(() => capacity([volume(10, 20)], 1, 0));
  assert.throws(() => capacity([volume(50)], 0, 0));
  assert.throws(() => capacity([volume(50)], 1, -1));
  assert.equal(capacity([volume(50)], 2, 0).full_copy_ceiling_bytes, null);
});
test('a fourth node can receive mirrors even when all owners are balanced', () => {
  const ids = ['a', 'b', 'c', 'd'];
  const volumes = ids.map(node_id => ({ node_id, ...volume(50) }));
  const ranges = [];
  for (let i = 0; i < 3; i++) {
    const collection = ['orders', 'metrics', 'events'][i];
    for (const [j, owner_id] of ids.entries()) {
      const hot_mirror_replicas = ids.slice(0, 3).filter(id => id !== (j === 3 ? ids[i] : owner_id));
      ranges.push({ collection, range_id: j + 1, owner_id, hot_mirror_replicas });
    }
  }
  const topology = { peers: ids.map(node_id => ({ node_id })), ranges };
  topology.peers.push({ node_id: 'witness', is_witness: true });
  const preview = capacity(volumes, 3, 0, topology).equal_range_preview;
  assert.deepEqual(preview.before, { a: 11, b: 11, c: 11, d: 3 });
  assert.deepEqual(preview.after, { a: 9, b: 9, c: 9, d: 9 });
  assert.equal(preview.moves.length, 6);
  const expanded = volumes.map(v => v.node_id === 'd' ? { ...v, ...volume(100) } : v);
  const weighted = capacity(expanded, 3, 0, topology).equal_range_preview;
  assert.deepEqual(weighted.after, { a: 8, b: 8, c: 8, d: 12 });
  assert.equal(weighted.moves.length, 9);
  const full = volumes.map(v => v.node_id === 'd' ? { ...v, volume_available_bytes: 0 } : v);
  assert.deepEqual(capacity(full, 3, 0, topology).equal_range_preview.moves, []);
  for (const move of preview.moves) {
    const range = ranges.find(r => r.collection === move.collection && r.range_id === move.range_id);
    assert.ok(range.hot_mirror_replicas.includes(move.from));
    assert.ok(![range.owner_id, ...range.hot_mirror_replicas].includes(move.to));
    range.hot_mirror_replicas = range.hot_mirror_replicas.map(id => id === move.from ? move.to : id);
  }
  assert.deepEqual(capacity(volumes, 3, 0, topology).equal_range_preview.moves, []);
  assert.throws(() => capacity(volumes.slice(1), 3, 0, topology));
  ranges[0].hot_mirror_replicas = ['d', 'd'];
  assert.throws(() => capacity(volumes, 3, 0, topology));
});
