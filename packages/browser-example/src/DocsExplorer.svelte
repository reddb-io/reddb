<script lang="ts">
  import Drawer from '../vendor/docs-ds/kits/base/dist/src/Drawer.svelte'
  import Button from '../vendor/docs-ds/kits/base/dist/src/Button.svelte'
  import TableExplorer from '../vendor/docs-ds/kits/data/dist/src/TableExplorer.svelte'
  import type { Result, Rows } from './docs-graph'
  import { isFlightMode } from './docs-flights'
  let { open = $bindable(false), result, edges, title, error, busy, tables, mode = $bindable(), source = $bindable(), target = $bindable(), airports, browse, inspect, edit, viewQuery, rerun }: {
    open: boolean; result?: Result; edges?: Rows; title: string; error: string; busy: boolean; tables: string[]
    mode: string; source: string; target: string; airports: ReadonlyMap<string, string>
    browse: () => void; inspect: (table: string) => void; edit: () => void; viewQuery: () => void; rerun: () => void
  } = $props()
  const flight = $derived(isFlightMode(mode))
  const cities = $derived([...new Set(airports.values())].sort())
  let wide = $state(false), preferredView = $state('graph'), pathOnly = $state(false)
  const view = $derived(edges ? preferredView : 'table')
  $effect(() => { if (!open) { wide = false; preferredView = 'graph' } })
  $effect(() => { pathOnly = Boolean(result?.path) })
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
        const onPath = result?.pathEdges ? result.pathEdges.includes(i) : step >= 0 && path[step + 1] === target
        if (pathOnly && !onPath) continue
        for (const id of [source, target]) nodes.set(id, { id, label: id, data: flight ? { airport: id, city: airports.get(id) } : { station: id } })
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
      {#if flight}<Button variant="secondary" disabled={busy} onclick={viewQuery}>View query in console</Button>{/if}
      <Button variant="ghost" disabled={busy} onclick={edit}>Edit SQL</Button>
    </div>
    {#if flight && cities.length}
      <div class="tools-row" role="group" aria-label="Flight itinerary">
        <label>From <select aria-label="Departure city" value={source} disabled={busy} onchange={e => { source = e.currentTarget.value; rerun() }}>
          {#each cities as city}<option value={city}>{city}</option>{/each}
        </select></label>
        <label>To <select aria-label="Arrival city" value={target} disabled={busy} onchange={e => { target = e.currentTarget.value; rerun() }}>
          {#each cities as city}<option value={city}>{city}</option>{/each}
        </select></label>
        <label>Optimize for <select aria-label="Route criterion" value={mode} disabled={busy} onchange={e => { mode = e.currentTarget.value; rerun() }}>
          <option value="flight-stops">Fewest connections</option><option value="flight-fare">Lowest fare</option>
        </select></label>
      </div>
    {:else if mode === 'bfs'}
      <div class="tools-row"><label>From <input bind:value={source}></label><label>To <input bind:value={target}></label>
        <Button variant="secondary" disabled={busy} onclick={rerun}>Find path</Button></div>
    {/if}
    </section>
    {#if busy}<p class="tool-message" role="status">Working…</p>{/if}
    {#if error}<p class="tool-error" role="alert">{error}</p>{/if}
    {#if result}
      {#if flight}<p class="result-summary" role="status"><strong>{source} → {target}</strong><br>{result.summary}</p>
      {:else}<p class="result-summary"><strong>{title}</strong> · {result.rows.length} {result.rows.length === 1 ? 'row' : 'rows'}
        {#if result.path} · {result.path.join(' → ')} ({result.path.length - 1} hops){/if}</p>{/if}
      {#if !flight || result.rows.length}
      <section class="visualization" aria-label={view === 'graph' ? 'Graph visualization' : 'Table visualization'}>
      <div class="tools-row view-toolbar"><h3>{view === 'graph' ? 'Graph canvas' : 'Result table'}</h3>
      {#if edges}
        <Button variant="secondary" aria-pressed={view === 'table'} onclick={() => preferredView = 'table'}>Table view</Button>
        <Button variant="secondary" aria-pressed={view === 'graph'} onclick={() => preferredView = 'graph'}>Graph view</Button>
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
      {/if}
    {:else if !error && !busy}
      <p class="tool-message">Choose a table or run an example to explore its data.</p>
    {/if}
  {/if}
</Drawer>
