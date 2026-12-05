<script lang="ts">
  import Drawer from '../vendor/docs-ds/kits/base/dist/src/Drawer.svelte'
  import Button from '../vendor/docs-ds/kits/base/dist/src/Button.svelte'
  import TableExplorer from '../vendor/docs-ds/kits/data/dist/src/TableExplorer.svelte'
  import type { Result, Rows } from './docs-graph'
  let { open = $bindable(false), result, edges, title, error, busy, tables, mode, source = $bindable(), target = $bindable(), browse, inspect, edit, rerun }: {
    open: boolean; result?: Result; edges?: Rows; title: string; error: string; busy: boolean; tables: string[]
    mode: string; source: string; target: string; browse: () => void; inspect: (table: string) => void; edit: () => void; rerun: () => void
  } = $props()
  let wide = $state(false), view = $state('table'), pathOnly = $state(false)
  $effect(() => { if (!open) wide = false })
  $effect(() => { view = edges ? 'graph' : 'table'; pathOnly = Boolean(result?.path) })
  const columns = $derived(result?.columns.map((header, index) => ({ key: String(index), header })) ?? [])
  const rows = $derived(result?.rows.slice(0, 100).map(row => Object.fromEntries(row.map((v, i) => [String(i), typeof v === 'object' ? JSON.stringify(v) : v]))) ?? [])
  const graph = $derived.by(() => {
    const nodes = new Map<string, {id: string; label: string; data: Record<string, unknown>}>()
    const links = []
    if (edges) {
      const from = edges.columns.indexOf('origin'), to = edges.columns.indexOf('destination')
      const path = result?.path ?? []
      for (const [i, row] of edges.rows.slice(0, 1000).entries()) {
        const source = String(row[from]), target = String(row[to])
        const step = path.indexOf(source)
        const onPath = step >= 0 && path[step + 1] === target
        if (pathOnly && !onPath) continue
        for (const id of [source, target]) nodes.set(id, { id, label: id, data: { station: id } })
        links.push({ id: 'edge-' + i, source, target, label: onPath ? 'Route' : 'Connection', data: Object.fromEntries(edges.columns.map((key, j) => [key, row[j]])) })
      }
      if (pathOnly && path.length === 1) nodes.set(path[0], { id: path[0], label: path[0], data: { station: path[0] } })
    }
    return { nodes: [...nodes.values()], edges: links }
  })
</script>
<Drawer bind:open title="Data explorer" side="right" class={'explorer' + (wide ? ' wide' : '')}>
  {#snippet header({ close })}
    <div class="tools-row drawer-title"><h2>Data explorer</h2>
      <Button variant="secondary" aria-pressed={wide} onclick={() => wide = !wide}>{wide ? 'Restore size' : 'Maximize explorer'}</Button>
      <Button variant="ghost" onclick={close}>Close explorer</Button>
    </div>
  {/snippet}
  {#if open}
    <section class="explorer-controls" aria-label="Data source">
    <div class="tools-row">
      <Button variant="secondary" disabled={busy} onclick={browse}>Browse tables</Button>
      {#if tables.length}
        <label>Table <select aria-label="Table" disabled={busy} onchange={e => { if (e.currentTarget.value) inspect(e.currentTarget.value); e.currentTarget.value = '' }}>
          <option value="">Choose a table</option>{#each tables as table}<option value={table}>{table}</option>{/each}
        </select></label>
      {/if}
      <Button variant="ghost" onclick={edit}>Edit SQL</Button>
    </div>
    {#if mode === 'bfs'}
      <div class="tools-row"><label>From <input bind:value={source}></label><label>To <input bind:value={target}></label>
        <Button variant="secondary" disabled={busy} onclick={rerun}>Find path</Button></div>
    {/if}
    </section>
    {#if busy}<p class="tool-message" role="status">Working…</p>{/if}
    {#if error}<p class="tool-error" role="alert">{error}</p>{/if}
    {#if result}
      <p class="result-summary"><strong>{title}</strong> · {result.rows.length} {result.rows.length === 1 ? 'row' : 'rows'}
        {#if result.path} · {result.path.join(' → ')} ({result.path.length - 1} hops){/if}</p>
      <section class="visualization" aria-label={view === 'graph' ? 'Graph visualization' : 'Table visualization'}>
      <div class="tools-row view-toolbar"><h3>{view === 'graph' ? 'Graph canvas' : 'Result table'}</h3>
      {#if edges}
        <Button variant="secondary" aria-pressed={view === 'table'} onclick={() => view = 'table'}>Table view</Button>
        <Button variant="secondary" aria-pressed={view === 'graph'} onclick={() => view = 'graph'}>Graph view</Button>
        {#if result.path && view === 'graph'}<label><input type="checkbox" bind:checked={pathOnly} style="width:auto"> Route only</label>{/if}
      {/if}</div>
      {#if view === 'graph' && edges}
        {#if edges.rows.length > 1000}<p>Showing the first 1,000 edges.</p>{/if}
        {#await import('../vendor/docs-ds/kits/data/dist/src/GraphExplorer.svelte')}
          <p>Loading graph…</p>
        {:then module}
          <module.default label="Graph result" data={graph} context={title}/>
        {:catch failure}<p role="alert">{String(failure)}</p>{/await}
      {:else}
        {#key result}<TableExplorer label="Query result" {columns} {rows} rowKey={(_, i) => i} total={result.rows.length} context={title}/>{/key}
      {/if}
      </section>
    {:else if !error && !busy}
      <p class="tool-message">Choose a table or run an example to explore its data.</p>
    {/if}
  {/if}
</Drawer>
