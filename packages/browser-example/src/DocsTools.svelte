<script lang="ts">
  import { onMount, tick, type ComponentProps } from 'svelte'
  import { Terminal } from '@lucide/svelte'
  import BottomNavigation from '../vendor/docs-ds/kits/app/dist/src/composites/BottomNavigation.svelte'
  import DeveloperPanel from '../vendor/docs-ds/kits/data/dist/src/DeveloperPanel.svelte'
  import DeveloperRequestInspector from '../vendor/docs-ds/kits/data/dist/src/DeveloperRequestInspector.svelte'
  import Button from '../vendor/docs-ds/kits/base/dist/src/Button.svelte'
  import type { DeveloperRequest } from '../vendor/docs-ds/kits/data/dist/src/developer-panel'
  import DocsDatabase from './DocsDatabase.svelte'
  import DocsExplorer from './DocsExplorer.svelte'
  import { analyzeGraph, type Rows, type Result } from './docs-graph'
  import * as engine from './docs-engine'

  import type { TimeInterval } from '../vendor/docs-ds/kits/data/dist/src/intervals'
  import type { RequestPhase } from '../vendor/docs-ds/kits/data/dist/src/developer-panel'

  let { navigation }: { navigation?: Pick<ComponentProps<typeof BottomNavigation>, 'items' | 'label' | 'currentId'> } = $props()
  let toolsEdge: HTMLDivElement
  async function toggleConsole() {
    consoleOpen = !consoleOpen
    if (consoleOpen) {
      await tick()
      toolsEdge.querySelector<HTMLButtonElement>('[role="tab"][aria-selected="true"]')?.focus()
    }
  }
  function restoreDockFocus(open: boolean) {
    if (!open) toolsEdge.querySelector<HTMLButtonElement>('[data-navigation-item="console"]')?.focus()
  }

  type Entry = DeveloperRequest & { sql: string; mode: string; start: string; end: string; startedAt?: number }
  const historyKey = 'reddb-docs-query-history-v1'
  function readHistory(): Entry[] {
    try {
      const entries: unknown = JSON.parse(sessionStorage.getItem(historyKey) ?? '[]')
      return Array.isArray(entries) ? entries.filter(e => e && typeof e.sql === 'string' && typeof e.id === 'string') : []
    } catch { return [] }
  }
  let history = $state<Entry[]>(readHistory()), storageNote = $state('')
  let consoleOpen = $state(false), drawerOpen = $state(false), busy = $state(false)
  let sql = $state('SELECT 42 AS answer'), mode = $state(''), source = $state('Harbor'), target = $state('Observatory')
  let title = $state('Query result'), error = $state(''), status = $state('')
  let result = $state<Result>(), edges = $state<Rows>(), tables = $state<string[]>([])
  let editor = $state<HTMLTextAreaElement>()
  let panelVersion = $state(0), composing = $state(false), outcome = $state('all')
  const shown = $derived(history.filter(entry => outcome === 'all' || entry.status === outcome))
  const intervals = $derived.by((): TimeInterval[] => {
    const measured = shown.filter(entry => entry.startedAt !== undefined && entry.durationMs !== undefined).slice(-40)
    return measured.map(entry => {
      const start = entry.startedAt! - measured[0].startedAt!
      return { id: entry.id, label: entry.sql, start, end: start + entry.durationMs!,
        tone: entry.error ? 'danger' : 'success', attributes: { Status: entry.status, Result: entry.error || entry.responseBody || '' } }
    })
  })
  const ms = (value: number) => value < 1000 ? value.toFixed(1) + ' ms' : (value / 1000).toFixed(2) + ' s'
  function save(entries: Entry[]) {
    history = entries
    try { sessionStorage.setItem(historyKey, JSON.stringify(entries)); storageNote = '' }
    catch { storageNote = 'Session storage is unavailable or full. New queries are kept on this page.' }
  }
  function resetResult() { result = undefined; edges = undefined; tables = []; error = ''; status = '' }

  async function execute() {
    if (busy || !sql.trim()) return
    busy = true; error = ''; edges = undefined; result = undefined; drawerOpen = true
    const statement = sql, algorithm = mode, start = source, end = target
    const time = new Date(), began = performance.now()
    let summary = ''
    const phases: RequestPhase[] = []
    try {
      const data = await engine.query(statement)
      const queryEnd = performance.now() - began
      phases.push({ label: 'Wasm query', startMs: 0, durationMs: queryEnd })
      const mutation = /^(INSERT|UPDATE|DELETE|CREATE|DROP|ALTER)\b/i.test(statement.trim()) && data.columns[0] === 'affectedRows'
      summary = mutation ? String(data.rows[0]?.[0] ?? 0) + ' rows affected' : data.rows.length + ' rows returned'
      result = algorithm ? analyzeGraph(algorithm, data, start, end) : data
      if (algorithm) phases.push({ label: 'Graph analysis', startMs: queryEnd, durationMs: performance.now() - began - queryEnd })
      if (data.columns.includes('origin') && data.columns.includes('destination')) edges = data
    } catch (e) {
      if (!phases.length) phases.push({ label: 'Wasm query', startMs: 0, durationMs: performance.now() - began })
      error = e instanceof Error ? e.message : String(e)
    } finally {
      status = error ? 'Failed' : summary
      save([...history, {
        id: crypto.randomUUID(), sql: statement, mode: algorithm, start, end, method: statement.trim().split(/\s+/)[0].toUpperCase(),
        target: statement.trim().replace(/^\S+\s*/, ''), source: engine.databaseName() || 'Wasm', timeLabel: time.toLocaleTimeString(),
        startedAt: performance.timeOrigin + began, durationMs: performance.now() - began, phases,
        status: error ? 'Error' : 'OK', requestBody: statement, responseBody: summary,
        error: error || undefined,
      }])
      busy = false
    }
  }
  async function browse() {
    if (busy) return
    busy = true; error = ''
    try { tables = (await engine.openSample()).tables }
    catch (e) { error = e instanceof Error ? e.message : String(e) }
    finally { busy = false }
  }
  function inspect(table: string) {
    if (!tables.includes(table) || busy) return
    sql = 'SELECT * FROM "' + table.replaceAll('"', '""') + '" LIMIT 100'
    mode = ''; title = table
    void execute()
  }
  async function editEntry(request?: DeveloperRequest) {
    if (request) {
      const entry = history.find(item => item.id === request.id)
      if (!entry) return
      sql = entry.sql; mode = entry.mode; source = entry.start; target = entry.end
    }
    if (!editor?.isConnected) panelVersion++
    composing = true; drawerOpen = false; consoleOpen = true
    await tick()
    editor?.focus()
  }
  function openExample(figure: HTMLElement) {
    if (busy) return
    sql = figure.querySelector('code')!.textContent ?? ''
    title = figure.querySelector('figcaption span')?.textContent?.replace('›_', '').trim() || 'Example'
    mode = figure.dataset.graph ? figure.dataset.example! : ''
    source = 'Harbor'; target = 'Observatory'
    void execute()
  }
  onMount(() => {
    const trigger = document.querySelector<HTMLButtonElement>('[data-explore]')!
    const open = () => { drawerOpen = true; if (!result && !busy) void browse() }
    const examples = (event: MouseEvent) => {
      const figure = (event.target as Element).closest('[data-run]')?.closest<HTMLElement>('[data-example]')
      if (figure) openExample(figure)
    }
    trigger.addEventListener('click', open)
    trigger.disabled = false
    document.addEventListener('click', examples)
    return () => { trigger.removeEventListener('click', open); document.removeEventListener('click', examples) }
  })
  $effect(() => { document.querySelector('[data-explore]')?.setAttribute('aria-expanded', String(drawerOpen)) })
  $effect(() => { for (const button of document.querySelectorAll<HTMLButtonElement>('[data-run]')) button.disabled = busy })
</script>

{#snippet outcomeFilter()}
  <label>Status <select bind:value={outcome}>
    <option value="all">All queries</option><option value="OK">Successful</option><option value="Error">Failed</option>
  </select></label>
{/snippet}
<div class="tools-edge" class:has-dock={navigation} bind:this={toolsEdge}>
<div class="panel-space" class:collapsed={!consoleOpen} id="docs-console-space">
{#key panelVersion}
<DeveloperPanel contained label={'Developer console' + (status ? ' · ' + status : '')} bind:open={consoleOpen} onopenchange={restoreDockFocus}
  contexts={[{ value: 'requests', label: 'Queries' }, { value: 'timings', label: 'Waterfall' }, { value: 'database', label: 'Local database' }]}>
  {#snippet contextContent({ value })}
    {#if value === 'requests'}
      <div class="query-console">
        <div class="tools-row console-controls">
          {@render outcomeFilter()}
          <span>{history.length} {history.length === 1 ? 'query' : 'queries'} this session</span>
          <Button variant="secondary" size="sm" aria-expanded={composing} onclick={() => composing = !composing}>SQL editor</Button>
        </div>
        {#if composing}
          <div class="tools-form">
            <textarea aria-label="SQL editor" bind:this={editor} bind:value={sql} spellcheck="false" onkeydown={e => {
              if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') { e.preventDefault(); title = 'Query result'; void execute() }
            }}></textarea>
            <div class="tools-row"><Button size="sm" disabled={busy || !sql.trim()} onclick={() => { title = 'Query result'; void execute() }}>Run query</Button>
            {#if mode}<span>{mode}</span><Button size="sm" variant="secondary" onclick={() => mode = ''}>Switch to SQL</Button>{/if}</div>
          </div>
        {/if}
        {#if storageNote}<p role="status">{storageNote}</p>{/if}
        <div class="query-history">
          <DeveloperRequestInspector requests={shown} onrequestschange={() => save([])}>
            {#snippet requestActions(request)}<Button size="sm" variant="secondary" onclick={() => editEntry(request)}>Edit query</Button>{/snippet}
          </DeveloperRequestInspector>
        </div>
      </div>
    {:else if value === 'timings'}
      <div class="tools-row console-controls">{@render outcomeFilter()}<span>Last {intervals.length} measured queries</span></div>
      {#if intervals.length}
        {#await import('../vendor/docs-ds/kits/data/dist/src/TraceWaterfall.svelte') then chart}
          <chart.default label="Query waterfall" data={intervals} formatTime={ms} formatDuration={ms} height={Math.max(90, intervals.length * 19 + 48)}/>
        {/await}
      {:else}<p class="tool-message">Run a matching query to see its timing.</p>{/if}
    {:else}<DocsDatabase bind:busy changed={resetResult}/>{/if}
  {/snippet}
</DeveloperPanel>
{/key}
</div>
{#if navigation}
  <div class="docs-dock" data-density="comfortable">
    <BottomNavigation label={navigation.label} currentId={navigation.currentId} items={[
      ...navigation.items,
      { id: 'console', label: 'Console', icon: Terminal, expanded: consoleOpen, controls: 'docs-console-space', onselect: toggleConsole },
    ]}/>
  </div>
{/if}
</div>
<DocsExplorer bind:open={drawerOpen} {result} {edges} {title} {error} {busy} {tables} {mode} bind:source bind:target {browse} {inspect} edit={() => editEntry()} rerun={execute}/>
