<script module lang="ts">
  declare const __FLIGHT_SAMPLE_SIZE__: { downloadMB: number; storageMB: number }
</script>
<script lang="ts">
  import { tick } from 'svelte'
  import { label, select } from '@reddb-io/design-system/base/recipes'
  import { Button, Checkbox, Drawer, EmptyState, Heading, Input, Progress, Skeleton } from '@reddb-io/design-system/base'
  import { Database } from '@lucide/svelte'
  import TableExplorer from '@reddb-io/design-system/data/TableExplorer'
  import type { Result, Rows, NativeType } from './docs-graph'
  import DocsNativeValues from './DocsNativeValues.svelte'
  import DocsCollectionValues from './DocsCollectionValues.svelte'
  import type { ExplorerCollection } from './docs-collections'
  import { isFlightMode } from './docs-flights'
  let { open = $bindable(false), result, edges, title, error, busy, collections, setup, progress, confirmSetup, closed, mode = $bindable(), source = $bindable(), target = $bindable(), airports, cityCountries, browse, inspect, inspectNative, edit, viewQuery, rerun }: {
    open: boolean; result?: Result; edges?: Rows; title: string; error: string; busy: boolean; collections?: ExplorerCollection[]
    setup?: { note: string; allowEmpty: boolean }; progress?: { label: string; fraction?: number }; confirmSetup: (empty?: boolean) => void; closed: () => void
    inspectNative: (type: NativeType, key: string | number) => void
    mode: string; source: string; target: string; airports: ReadonlyMap<string, string>
    cityCountries: ReadonlyMap<string, string>
    browse: () => void; inspect: (collection: string) => void; edit: () => void; viewQuery: () => void; rerun: () => void
  } = $props()
  const models = $derived([...new Set(collections?.map(item => item.model))].sort())
  const flight = $derived(isFlightMode(mode))
  let cityFilter = $state('')
  const fold = (value: string) => value.normalize('NFD').replace(/\p{M}/gu, '').toLowerCase()
  const entries = $derived.by(() => {
    const codes = new Map<string, string[]>()
    for (const [code, city] of airports) {
      const existing = codes.get(city)
      if (existing) existing.push(fold(code))
      else codes.set(city, [fold(code)])
    }
    return [...codes].map(([name, codes]) => ({ name, codes, text: fold(name + ' ' + (cityCountries.get(name) ?? '')) }))
  })
  const cityCount = $derived(entries.length)

  const matches = $derived.by(() => {
    const term = fold(cityFilter.trim())
    const choices = new Set<string>()
    if (!term) {
      const available = new Set(entries.map(entry => entry.name))
      for (const name of ['Lisbon', 'Rome', 'Madrid', 'Paris', 'Oslo', 'São Paulo · BR-SP', 'Mexico City · MX-DIF', 'New York · US-NY', 'Toronto · CA-ON', 'Havana · CU-03']) if (available.has(name)) choices.add(name)
    } else {
      for (const entry of entries) if (entry.codes.includes(term) || fold(entry.name) === term) choices.add(entry.name)
    }
    for (const entry of entries) {
      if (choices.size >= 40) break
      if (entry.text.includes(term) || entry.codes.some(code => code.startsWith(term))) choices.add(entry.name)
    }
    return [...choices]
  })
  const cityOptions = $derived([...new Set([source, target, ...matches])])
  let wide = $state(false), preferredView = $state('auto'), pathOnly = $state(false)
  const singleCell = $derived(result?.columns.length === 1 && result.rows.length === 1 ? result.rows[0][0] : undefined)
  const json = $derived(singleCell !== null && typeof singleCell === 'object' ? JSON.stringify(singleCell, null, 2) : undefined)
  const view = $derived.by(() => {
    if (preferredView === 'json') return 'json'
    if (preferredView === 'table') return 'table'
    if (result?.collectionView === 'documents' || result?.collectionView === 'kv') return result.collectionView
    if (json) return 'document'
    if (edges && (preferredView === 'graph' || result?.path || result?.collectionView === 'graph')) return 'graph'
    return 'table'
  })
  const headings = { document: 'JSON document', documents: 'Document browser', kv: 'Key–value entries', graph: 'Graph canvas', table: 'Result table', json: 'JSON result' }
  const labels = { document: 'Document', documents: 'Document', kv: 'Key–value', graph: 'Graph', table: 'Table', json: 'JSON' }
  $effect(() => { if (!open) { wide = false; preferredView = 'auto'; cityFilter = '' } })
  $effect(() => { pathOnly = Boolean(result?.path) })
  const columns = $derived(result?.columns.map((header, index) => ({ key: String(index), header })) ?? [])
  const rows = $derived(result?.rows.slice(0, 100).map(row => Object.fromEntries(row.map((v, i) => [String(i), typeof v === 'object' ? JSON.stringify(v) : v]))) ?? [])
  const graph = $derived.by(() => {
    const nodes = new Map<string, {id: string; label: string; data: Record<string, unknown>}>()
    const links = []
    if (edges) {
      const from = edges.columns.indexOf('origin'), to = edges.columns.indexOf('destination')
      const path = result?.path ?? []
      const visible = pathOnly && result?.pathEdges ? result.pathEdges : edges.rows.slice(0, 1000).map((_, i) => i)
      for (const i of visible) {
        const row = edges.rows[i]
        if (row[from] == null || row[to] == null) continue
        const source = String(row[from]), target = String(row[to])
        const step = path.indexOf(source)
        const onPath = result?.pathEdges ? result.pathEdges.includes(i) : step >= 0 && path[step + 1] === target
        if (pathOnly && !onPath) continue
        for (const id of [source, target]) nodes.set(id, { id, label: id, data: flight ? { airport: id, city: airports.get(id) } : { node: id } })
        links.push({ id: 'edge-' + i, source, target, label: onPath ? 'Route' : 'Connection', data: Object.fromEntries(edges.columns.map((key, j) => [key, row[j]])) })
      }
      if (pathOnly && path.length === 1) nodes.set(path[0], { id: path[0], label: path[0], data: { node: path[0] } })
    }
    return { nodes: [...nodes.values()], edges: links }
  })
</script>
<Drawer bind:open onopenchange={value => { if (!value) closed() }} title="Data explorer" side="right" class={'explorer' + (wide ? ' wide' : '')}>
  {#snippet header({ close })}
    <div class="tools-row drawer-title"><Heading level={2}>Data explorer</Heading>
      <Button class="explorer-resize" variant="secondary" icon={wide ? 'restore' : 'maximize'} aria-pressed={wide} onclick={() => wide = !wide}>{wide ? 'Restore size' : 'Maximize explorer'}</Button>
      <Button variant="ghost" icon="x" onclick={close}>Close explorer</Button>
    </div>
  {/snippet}
  {#if open}
    {#if progress}
      <div class="explorer-setup">
        <div class="connection-progress">
          <p role="status">{progress.label}</p>
          <Progress label={progress.label} max={1} value={progress.fraction} summary={false} />
        </div>
      </div>
    {:else if setup}
      <div class="explorer-setup">
        <EmptyState title="Create a local airport database?" bordered={false}
          description={`Explore airports, routes and fares with RedDB running in your browser. The sample downloads about ${__FLIGHT_SAMPLE_SIZE__.downloadMB} MB and uses about ${__FLIGHT_SAMPLE_SIZE__.storageMB} MB of local storage. You can return to it after reloading the page.`}>
          {#snippet media()}<Database size={28}/>{/snippet}
          {#snippet actions()}
            {#if setup.note}<p>{setup.note}</p>{/if}
            {#if error}<p class="tool-error" role="alert">{error}</p>{/if}
            <Button disabled={busy} onclick={() => confirmSetup()}>Create local database</Button>
            {#if setup.allowEmpty}
              <Button variant="secondary" disabled={busy} onclick={() => confirmSetup(true)}>Start with an empty database</Button>
            {/if}
          {/snippet}
        </EmptyState>
      </div>
    {:else}
    <section class="explorer-controls" aria-label="Data source">
    <div class="tools-row">
      <Button variant="secondary" disabled={busy} onclick={browse}>{collections ? 'Refresh collections' : 'Browse collections'}</Button>
      {#if collections?.length}
        <label class={label()}>Collection <select class={select({ size: 'sm', class: 'w-auto max-w-full' })} aria-label="Collection" disabled={busy} value={collections?.some(item => item.name === title) ? title : ''} onchange={e => { preferredView = 'auto'; inspect(e.currentTarget.value) }}>
          <option value="" disabled>Choose a collection</option>
          {#each models as model}
            <optgroup label={'Model · ' + model}>
              {#each collections.filter(item => item.model === model) as item}<option value={item.name}>{item.name} · {model}</option>{/each}
            </optgroup>
          {/each}
        </select></label>
      {/if}
      {#if result}<Button variant="secondary" disabled={busy} onclick={viewQuery}>View query in console</Button>{/if}
      {#if !result?.transaction}<Button variant="ghost" icon="pencil" disabled={busy} onclick={edit}>Edit SQL</Button>{/if}
    </div>
    {#if flight && cityCount}
      <label class={label({ class: 'city-search' })}>Find a city or airport
        <Input size="sm" type="search" bind:value={cityFilter} placeholder="City, country or airport code" />
        <span>{cityCount.toLocaleString('en-US')} cities</span>
      </label>
      {#if cityFilter.trim() && !matches.length}<p role="status">No matching city or airport.</p>{/if}
      <div class="tools-row" role="group" aria-label="Flight itinerary">
        <label class={label()}>From <select class={select({ size: 'sm', class: 'w-auto max-w-full' })} aria-label="Departure city" value={source} disabled={busy} onchange={e => { source = e.currentTarget.value; rerun() }}>
          {#each cityOptions as city}<option value={city}>{city}</option>{/each}
        </select></label>
        <label class={label()}>To <select class={select({ size: 'sm', class: 'w-auto max-w-full' })} aria-label="Arrival city" value={target} disabled={busy} onchange={e => { target = e.currentTarget.value; rerun() }}>
          {#each cityOptions as city}<option value={city}>{city}</option>{/each}
        </select></label>
        <label class={label()}>Optimize for <select class={select({ size: 'sm', class: 'w-auto max-w-full' })} aria-label="Route criterion" value={mode} disabled={busy} onchange={e => { mode = e.currentTarget.value; rerun() }}>
          <option value="flight-stops">Fewest connections</option><option value="flight-fare">Lowest fare</option>
        </select></label>
      </div>
    {:else if mode === 'bfs'}
      <div class="tools-row"><label class={label()}>From <Input size="sm" bind:value={source} /></label><label class={label()}>To <Input size="sm" bind:value={target} /></label>
        <Button variant="secondary" disabled={busy} onclick={rerun}>Find path</Button></div>
    {/if}
    </section>
    {#if busy}<p class="tool-message" role="status">Running your query…</p>{/if}
    {#if error}<p class="tool-error" role="alert">{error}</p>{/if}
    {#if result}
      {#if flight}<p class="result-summary" role="status"><strong>{source} → {target}</strong><br>{result.summary}</p>
      {:else}<p class="result-summary"><strong>{title}</strong> · {result.rows.length} {result.rows.length === 1 ? 'row' : 'rows'}
        {#if result.path} · {result.path.join(' → ')} ({result.path.length - 1} hops){/if}</p>{/if}
      {#if mode === 'route-lab'}<a href={(document.body.dataset.root ?? './') + 'reference/directed-path-edges/#weight'}>Read the weight contract</a>{/if}
      {#if result.series || result.points}<DocsNativeValues {result} inspect={inspectNative}/>{/if}
      {#if result.nativeType}
        <section class="visualization" aria-label={'Native ' + result.nativeType + ' value'}>
          <div class="view-toolbar"><Heading level={3}>{result.nativeType}</Heading></div>
          {#if result.nativeType === 'TIMESERIES' && result.rows.length}<pre class="json-document"><code>{JSON.stringify(Object.fromEntries(result.columns.map((key, i) => [key, result.rows[0][i]])), null, 2)}</code></pre>
          {:else if singleCell !== undefined}<pre class="json-document"><code>{json ?? String(singleCell)}</code></pre>
          {:else}<p class="tool-message">This record is no longer in the local database.</p>{/if}
        </section>
      {:else if !flight || result.rows.length}
      <section class="visualization" aria-label={labels[view] + ' visualization'}>
      <div class="tools-row view-toolbar"><Heading level={3}>{headings[view]}</Heading>
      {#if edges || json || result.collectionView || view === 'json'}
        <Button variant="secondary" aria-pressed={view === 'table'} onclick={() => preferredView = 'table'}>Table view</Button>
      {/if}
      <Button variant="secondary" aria-pressed={view === 'json'} onclick={() => preferredView = 'json'}>JSON view</Button>
      {#if result.collectionView === 'documents' || result.collectionView === 'kv'}
        <Button variant="secondary" aria-pressed={view === result.collectionView} onclick={() => preferredView = 'auto'}>{labels[result.collectionView]} view</Button>
      {:else if json}
        <Button variant="secondary" aria-pressed={view === 'document'} onclick={() => preferredView = 'document'}>Document view</Button>
      {/if}
      {#if edges}
        <Button variant="secondary" aria-pressed={view === 'graph'} onclick={() => preferredView = 'graph'}>Graph view</Button>
        {#if result.path && view === 'graph' && mode !== 'route-lab'}<Checkbox label="Route only" bind:checked={pathOnly} />{/if}
      {/if}</div>
      {#if view === 'json'}
        {#if result.rows.length > 100}<p>Showing the first 100 rows.</p>{/if}
        <pre class="json-document"><code>{JSON.stringify({ columns: result.columns, rows: result.rows.slice(0, 100) }, (_, v) => typeof v === 'bigint' ? v.toString() : v, 2)}</code></pre>
      {:else if view === 'documents' || view === 'kv'}
        {#key result}<DocsCollectionValues {result} {view}/>{/key}
      {:else if view === 'document'}
        <pre class="json-document"><code>{json}</code></pre>
      {:else if view === 'graph' && edges}
        {#if edges.rows.length > 1000 && !pathOnly}<p>Showing the first 1,000 edges.</p>{/if}
        {#await import('@reddb-io/design-system/data/GraphExplorer')}
          <Skeleton shape="graph" rows="fill" label="Loading graph" />
        {:then module}
          <module.default label="Graph result" data={graph} context={title}/>
        {:catch failure}<p role="alert">{String(failure)}</p>{/await}
      {:else}
        {#key result}<TableExplorer label="Query result" {columns} {rows} rowKey={(_, i) => i} total={result.rows.length} context={title}/>{/key}
      {/if}
      </section>
      {/if}
    {:else if busy && !error}
      <!-- The drawer opens in an effect. Let it become measurable before Skeleton fills it. -->
      {#await tick() then}
        <div class="tool-message">
          <Skeleton rows="fill" shape={mode === 'graph' || mode === 'route-lab' || flight ? 'graph'
            : mode === 'documents' ? 'document' : mode === 'kv' ? 'list' : 'table'} />
        </div>
      {/await}
    {:else if !error}
      <p class="tool-message">{collections?.length === 0 ? 'This database has no collections.' : 'Choose a collection or run an example to explore its data.'}</p>
    {/if}
    {/if}
  {/if}
</Drawer>
