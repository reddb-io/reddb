<script lang="ts">
  import { Button, Input, Skeleton } from '@reddb-io/design-system/base'
  import { label, select } from '@reddb-io/design-system/base/recipes'
  import { onMount, tick, type ComponentProps } from 'svelte'
  import { List, Terminal } from '@lucide/svelte'
  import { BottomNavigation } from '@reddb-io/design-system/app'
  import DeveloperPanel from '@reddb-io/design-system/data/DeveloperPanel'
  import DeveloperRequestInspector from '@reddb-io/design-system/data/DeveloperRequestInspector'
  import DocsDatabase from './DocsDatabase.svelte'
  import DocsExplorer from './DocsExplorer.svelte'
  import { analyzeGraph, type Rows, type Result, type NativeType } from './docs-graph'
  import { fetchFare, priceHistory, serveFareRequests } from './docs-fares'
  import * as engine from './docs-engine'
  import { cloudEnabled, returning, signIn, finishSignIn } from './docs-cloud'
  import type { ExplorerCollection } from './docs-collections'
  import { isFlightMode, flightQuery, flightLegs, flightDetailsQuery, flightResult } from './docs-flights'
  import { bindFareTransaction, formatFare } from './fare-transaction'
  import { bindRouteLab, openRouteLab } from './route-lab'


  type DeveloperRequest = ComponentProps<typeof DeveloperRequestInspector>['requests'][number]
  type RequestPhase = NonNullable<DeveloperRequest['phases']>[number]

  let { navigation, showInline }: { navigation?: Pick<ComponentProps<typeof BottomNavigation>, 'items' | 'label' | 'currentId'>
    showInline: (example?: string, value?: Result) => void } = $props()
  const dockLinks = $derived.by(() => {
    const items = navigation?.items ?? []
    const shortcuts = items.filter(item => item.label === 'Queries' || item.label === 'Lab')
    const current = items.find(item => item.id === navigation?.currentId)
    const first = current && !shortcuts.includes(current) ? current : items.find(item => item.label === 'Collections')
    return first ? [first, ...shortcuts] : shortcuts
  })
  let contentsOpen = $state(false)
  let toolsEdge: HTMLDivElement
  // Track the native panel even when switching editors replaces its keyed instance.
  $effect(() => {
    void panelVersion
    const dock = toolsEdge.querySelector<HTMLElement>('.docs-dock')
    const panel = toolsEdge.querySelector<HTMLElement>('[data-developer-panel]')
    const root = document.documentElement.style
    const observer = new ResizeObserver(entries => {
      for (const entry of entries) {
        const height = entry.borderBoxSize[0].blockSize
        root.setProperty(entry.target === dock ? '--dock' : '--console-height', height + 'px')
        // Navigation keeps its place behind the expanded or maximized console.
        if (entry.target === panel && !consoleOpen && height) root.setProperty('--bar', height + 'px')
      }
    })
    if (dock) observer.observe(dock, { box: 'border-box' })
    if (panel) observer.observe(panel, { box: 'border-box' })
    return () => observer.disconnect()
  })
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

  type Entry = DeveloperRequest & { sql: string; mode: string; start: string; end: string; preset?: boolean; startedAt?: number; directCents?: number }
  const historyKey = 'reddb-docs-query-history-v1'
  function readHistory(): Entry[] {
    try {
      const entries: unknown = JSON.parse(sessionStorage.getItem(historyKey) ?? '[]')
      return Array.isArray(entries) ? entries.filter(e => e && typeof e.sql === 'string' && typeof e.id === 'string') : []
    } catch { return [] }
  }
  let history = $state<Entry[]>(readHistory()), storageNote = $state('')
  let consoleOpen = $state(returning), drawerOpen = $state(false), busy = $state(returning)
  let cloudNote = $state(''), cloudError = $state(''), connected = $state(false)
  let question = $state(''), answer = $state<Awaited<ReturnType<typeof engine.askCloud>>>()
  let expiry: number | undefined
  async function login() {
    if (busy) return
    busy = true; cloudError = ''
    try {
      await engine.connect(label => cloudNote = label ?? '', true)
      if (!engine.databaseName().startsWith('reddb-docs-samples-')) {
        cloudError = 'Choose the documentation sample before signing in. Restored files stay offline.'
        return
      }
      cloudNote = 'Opening sign-in…'
      await signIn(engine.databaseName(), engine.releaseForLogin)
    } catch { cloudError = 'Could not start sign-in. Check your connection and try again.' }
    finally { busy = false; cloudNote = '' }
  }
  async function completeLogin() {
    cloudNote = 'Checking sign-in…'
    try {
      const session = await finishSignIn(engine.databaseName(), label => cloudNote = label)
      cloudNote = 'Connecting your local sample…'
      await engine.connectCloud(session)
      connected = true
      expiry = window.setTimeout(() => void disconnect('AI access expired. Sign in again.'), session.expiresAt - Date.now())
    } catch { cloudError = 'Sign-in did not complete. Your local database is still available.' }
    finally { busy = false; cloudNote = '' }
  }
  async function disconnect(note = '') {
    clearTimeout(expiry)
    connected = false; answer = undefined; question = ''; cloudError = ''; cloudNote = note
    try { await engine.disconnectCloud() }
    catch { cloudError = 'Could not disconnect AI. Reload this page before continuing.' }
  }
  async function ask() {
    if (busy || !connected || !question.trim()) return
    busy = true; cloudError = ''; answer = undefined
    cloudNote = 'Running ASK on your local database with Cloud AI…'
    try {
      const reply = await engine.askCloud(question.trim())
      if (connected) answer = reply
    } catch { if (connected) cloudError = 'ASK could not complete. Check your connection or sign in again.' }
    finally { busy = false; if (connected) cloudNote = '' }
  }
  let sql = $state('SELECT 42 AS answer'), mode = $state(''), source = $state('Harbor'), target = $state('Observatory')
  let parameters = $state('')
  const acceptsParameters = $derived(!mode && /\$\d+|\?/.test(sql))
  let preset = $state(false)
  let directCents = $state(16000)
  let title = $state('Query result'), error = $state('')
  let result = $state.raw<Result>(), edges = $state.raw<Rows>(), collections = $state.raw<ExplorerCollection[]>()
  let setup = $state<{ note: string; allowEmpty: boolean; resume: () => Promise<void> }>()
  let progress = $state<{ label: string; fraction?: number }>()
  const report: engine.Progress = (label, fraction) => { progress = label === undefined ? undefined : { label, fraction } }
  let cityCountries = $state.raw(new Map<string, string>())
  let airports = $state.raw(new Map<string, string>())
  // Article code is already highlighted at build time. Load editing grammars on demand.
  let CodeField = $state.raw<typeof import('@reddb-io/design-system/data/CodeField').default>()
  let editorUnavailable = $state(false)
  let editor = $state<HTMLFormElement>()
  let panelVersion = $state(0), composing = $state(false), outcome = $state('all')
  const shown = $derived(history.filter(entry => outcome === 'all' || entry.status === outcome))
  function save(entries: Entry[]) {
    history = entries
    try { sessionStorage.setItem(historyKey, JSON.stringify(entries)); storageNote = '' }
    catch { storageNote = 'Session storage is unavailable or full. New queries are kept on this page.' }
  }
  function resetResult(deleted?: string, lastFile = false) {
    result = undefined; edges = undefined; collections = undefined; error = ''
    setup = undefined; progress = undefined
    if (deleted) save(lastFile ? [] : history.filter(entry => entry.source !== deleted))
    if (isFlightMode(mode)) { mode = ''; airports = new Map(); cityCountries = new Map() }
  }
  function needsSetup(e: unknown, resume: () => Promise<void>, allowEmpty = false) {
    if (!(e instanceof engine.SampleRequired)) return false
    if (drawerOpen) setup = { note: e.message, allowEmpty, resume }
    return true
  }
  async function confirmSetup(empty = false) {
    if (busy || !setup) return
    const { resume } = setup
    busy = true; error = ''
    try {
      if (empty) await engine.createEmpty()
      else await engine.connect(report, true)
    }
    catch (e) { error = e instanceof Error ? e.message : String(e); return }
    finally { busy = false; progress = undefined }
    setup = undefined
    if (drawerOpen) await resume()
  }

  async function execute(inline = false, bindings?: string) {
    if (busy || !sql.trim()) return
    busy = true; error = ''; edges = undefined; result = undefined; drawerOpen = true
    const algorithm = mode, start = source, end = target
    let statement = sql
    const statements: string[] = []
    const time = new Date(), began = performance.now()
    let summary = ''
    const phases: RequestPhase[] = []
    let phaseStart = began, phase = 'Wasm query'
    function finishPhase() {
      const now = performance.now()
      phases.push({ label: phase, startMs: phaseStart - began, durationMs: now - phaseStart })
      phaseStart = now
    }
    const flight = isFlightMode(algorithm)
    const criterion = algorithm === 'flight-fare' ? 'Lowest fare' : 'Fewest connections'
    try {
      let values: unknown[] = []
      if (bindings?.trim()) {
        let parsed: unknown
        try { parsed = JSON.parse(bindings) }
        catch { throw new Error('Enter parameters as a JSON array, for example [1, "Lisbon"].') }
        if (!Array.isArray(parsed)) throw new Error('Parameters must be a JSON array.')
        values = parsed
      }
      if (flight) {
        phase = 'Load airport catalog'
        statements.push(engine.catalogSql)
        const catalog = await engine.flightCatalog(report)
        airports = catalog.airports; cityCountries = catalog.cityCountries
        const codes = (city: string) => [...airports].filter(([, name]) => name === city).map(([code]) => code)
        const origins = codes(start), destinations = codes(end)
        if (!origins.length || !destinations.length) throw new Error('Choose cities served by the airport catalog.')
        sql = statement = flightQuery(algorithm, origins, destinations, preset)
        finishPhase()
      }
      phase = algorithm === 'route-lab' ? 'Prepare private graph' : 'Wasm query'
      const sandbox = algorithm === 'route-lab' ? await openRouteLab(directCents) : undefined
      if (sandbox) finishPhase()
      phase = flight ? (algorithm === 'flight-fare' ? 'Dijkstra · lowest fare' : 'BFS · fewest connections') : 'Wasm query'
      statements.push(statement)
      let data: Rows
      try {
        data = sandbox ? await sandbox.query(statement) : await engine.query(statement, report, values)
        finishPhase()
      } finally { await sandbox?.close() }
      if (/^(CREATE|DROP|ALTER)\b/i.test(statement.trim())) collections = undefined
      const mutation = /^(INSERT|UPDATE|DELETE|CREATE|DROP|ALTER)\b/i.test(statement.trim()) && data.columns[0] === 'affectedRows'
      summary = mutation ? String(data.rows[0]?.[0] ?? 0) + ' rows affected' : data.rows.length + ' rows returned'
      if (flight) {
        phase = 'Read flight details'
        const legs = flightLegs(data)
        let details: Rows = { columns: [], rows: [] }
        if (legs.length) {
          const lookup = flightDetailsQuery(legs)
          statements.push(lookup)
          details = await engine.query(lookup, report)
          edges = details
          finishPhase()
        }
        result = flightResult(legs, details, start, end)
      } else if (algorithm === 'route-lab') {
        result = data
        if (data.rows.length && ['step', 'edge_rid', 'from_label', 'to_label', 'weight'].every((key, i) => data.columns[i] === key)) {
          const path = [String(data.rows[0][2]), ...data.rows.map(row => String(row[3]))]
          result = { ...data, path }
          edges = { columns: ['step', 'edge_rid', 'origin', 'destination', 'weight'], rows: data.rows }
        }
      } else if (algorithm === 'fareHistory') {
        phase = 'Format the quoted fares and SQL averages'
        result = await priceHistory(data)
        finishPhase()
      } else if (algorithm === 'coordinates') {
        const code = data.columns.indexOf('code'), position = data.columns.indexOf('position')
        if (code < 0 || position < 0) throw new Error('Select code and position to map the airports.')
        const points = data.rows.slice(0, 100).map(row => {
          const id = row[code], point = row[position]
          if (typeof id !== 'string' || typeof point !== 'string') throw new Error('Expected an airport code and a GEOPOINT.')
          const coords = point.split(',')
          const [latitude, longitude] = coords.map(Number)
          if (coords.length !== 2 || !coords.every(v => v.trim()) || !Number.isFinite(latitude) || Math.abs(latitude) > 90
            || !Number.isFinite(longitude) || Math.abs(longitude) > 180) throw new Error('Expected a valid latitude,longitude pair.')
          return { id, label: id, latitude, longitude }
        })
        if (new Set(points.map(p => p.id)).size !== points.length) throw new Error('Select one point per airport code.')
        result = { ...data, points }
      } else if (algorithm === 'TIMESERIES' || algorithm === 'GEOPOINT') {
        result = { ...data, nativeType: algorithm }
      } else if (algorithm === 'graph' || algorithm === 'documents' || algorithm === 'kv') {
        result = { ...data, collectionView: algorithm }
      } else if (algorithm) {
        phase = 'Graph analysis'
        result = analyzeGraph(algorithm, data, start, end)
        finishPhase()
      } else result = data
      if (data.columns.includes('origin') && data.columns.includes('destination')) edges = data
      if (inline) { showInline(algorithm, result); drawerOpen = false }
    } catch (e) {
      // Article examples depend on the sample. A custom SQL statement can start from scratch.
      if (needsSetup(e, () => execute(inline, bindings), !algorithm && bindings !== undefined)) return
      finishPhase()
      error = e instanceof Error ? e.message : String(e)
    } finally { busy = false; progress = undefined }
    save([...history, {
      id: crypto.randomUUID(), sql: statement, mode: algorithm, start, end, preset: flight && preset, method: statement.trim().split(/\s+/)[0].toUpperCase(),
      target: flight ? start + ' → ' + end + ' · ' + criterion : statement.trim().replace(/^\S+\s*/, ''),
      source: algorithm === 'route-lab' ? 'Route lab (memory)' : engine.databaseName() || 'Wasm', timeLabel: time.toLocaleTimeString(),
      directCents: algorithm === 'route-lab' ? directCents : undefined,
      startedAt: performance.timeOrigin + began, durationMs: performance.now() - began, phases,
      status: error ? 'Error' : 'OK', requestBody: statements.join(';\n\n'),
      responseBody: flight && result ? summary + '\n' + result.summary : summary,
      error: error || undefined,
    }])
  }
  async function requestFare(refresh: boolean) {
    if (busy) return
    resetResult(); mode = ''; busy = true; drawerOpen = true
    sql = engine.latestFareSql; title = 'GET latest fare'
    const began = performance.now(), time = new Date()
    const target = new URL('./api/latest-fare', document.baseURI).pathname
    let responseBody = ''
    let responseHeaders: [string, string][] = []
    try {
      await engine.connect(report)
      report('Requesting the latest fare…')
      const response = await fetchFare(refresh)
      responseHeaders = [...response.headers]
      const body = await response.json()
      const status = String(response.status)
      title = 'GET latest fare · ' + status + ' · Cache ' + response.headers.get('X-Fare-Cache')
      responseBody = JSON.stringify(body)
      if (!response.ok) throw new Error(body.error || status)
      result = { columns: ['Quote'], rows: [[body]] }
    } catch (e) {
      if (needsSetup(e, () => requestFare(refresh))) return
      error = e instanceof Error ? e.message : String(e)
    } finally { busy = false; progress = undefined }
    const durationMs = performance.now() - began
    save([...history, { id: crypto.randomUUID(), sql, mode: '', start: '', end: '', method: 'GET', target,
      source: engine.databaseName() || 'Browser API', timeLabel: time.toLocaleTimeString(),
      startedAt: performance.timeOrigin + began, durationMs, status: error ? 'Error' : 'OK',
      phases: [{ label: title, startMs: 0, durationMs }], requestBody: 'GET ' + target,
      responseHeaders, responseBody, error: error || undefined }])
  }
  async function browse() {
    if (busy) return
    busy = true; error = ''
    try { collections = await engine.openSample(report) }
    catch (e) { if (!needsSetup(e, browse, true)) error = e instanceof Error ? e.message : String(e) }
    finally { busy = false; progress = undefined }
  }
  function inspect(name: string) {
    const collection = collections?.find(item => item.name === name)
    if (!collection || busy) return
    sql = collection.sql
    mode = collection.view === 'table' ? '' : collection.view
    title = name
    void execute()
  }
  export function inspectNative(type: NativeType, key: string | number) {
    if (busy) return
    if (type === 'TIMESERIES') {
      if (typeof key !== 'string' || !/^\d{1,20}$/.test(key)) return
      sql = "SELECT metric, timestamp, value, tags FROM fare_ticks WHERE metric = 'GIG-LHR' AND timestamp = " + key + ' ORDER BY rid DESC LIMIT 1'
      title = 'Fare · ' + new Date(Number(BigInt(key) / 1_000_000n)).toISOString().slice(0, 10)
    } else {
      if (typeof key !== 'string') return
      sql = "SELECT position FROM flight_airport_points WHERE code = '" + key.replaceAll("'", "''") + "'"
      title = 'Airport · ' + key
    }
    mode = type
    void execute()
  }
  async function editEntry(request?: DeveloperRequest) {
    if (request) {
      const entry = history.find(item => item.id === request.id)
      if (!entry) return
      parameters = ''
      sql = entry.sql; mode = entry.mode; source = entry.start; target = entry.end; preset = Boolean(entry.preset)
      if (mode === 'route-lab') directCents = entry.directCents ?? 16000
      if (isFlightMode(mode) && !sql.includes('directed_path_edges(')) mode = ''
    }
    if (!editor?.isConnected) panelVersion++
    composing = true; drawerOpen = false; consoleOpen = true
    editorUnavailable = false
    try { CodeField ??= (await import('@reddb-io/design-system/data/CodeField')).default }
    catch { editorUnavailable = true; return }
    await tick()
    editor?.querySelector('textarea')?.focus()
  }
  async function viewQuery() {
    panelVersion++
    outcome = 'all'; composing = false; drawerOpen = false; consoleOpen = true
    await tick()
    toolsEdge.querySelector<HTMLButtonElement>('[role="tab"][aria-selected="true"]')?.focus()
  }
  function openExample(figure: HTMLElement, button: HTMLButtonElement) {
    if (busy) return
    parameters = ''
    sql = figure.querySelector('code')!.textContent ?? ''
    title = figure.querySelector('figcaption span')?.textContent?.trim() || 'Example'
    mode = figure.dataset.graph || ['fareHistory', 'coordinates'].includes(figure.dataset.example!) ? figure.dataset.example! : ''
    if (button.dataset.from && button.dataset.to) {
      preset = figure.dataset.example === 'cityTrips'
      mode = 'flight-stops'; source = button.dataset.from; target = button.dataset.to
    } else { source = 'LIS'; target = 'FCO' }
    void execute(button.hasAttribute('data-native-load'))
  }
  onMount(() => {
    if (returning) void completeLogin()
    const lab = document.querySelector<HTMLFormElement>('[data-route-lab]')
    const unbindLab = lab && bindRouteLab(lab, async (statement, direct) => {
      if (busy) return { error: 'Another query is running.' }
      setup = undefined; mode = 'route-lab'; directCents = direct; sql = statement; title = 'Directed path edges'
      await execute()
      if (error || !result) return { error: error || 'No query result.' }
      return { sql: statement, columns: result.columns, rows: result.rows, phases: history.at(-1)?.phases }
    })
    const transactionForm = document.querySelector<HTMLFormElement>('[data-fare-transaction]')
    const unbindTransaction = transactionForm && bindFareTransaction(transactionForm, {
      acquire() {
        if (busy) return false
        busy = true
        return true
      },
      release() { busy = false },
      record({ sql, began, durationMs, responseBody, error }) {
        const startedAt = performance.timeOrigin + began
        const method = sql.split(' ')[0]
        save([...history, {
          id: crypto.randomUUID(), sql, mode: 'fare-transaction', start: '', end: '', method,
          target: sql.slice(method.length).trim() || 'GIG–LHR', source: 'Fare lab (memory)',
          timeLabel: new Date(startedAt).toLocaleTimeString(), startedAt, durationMs,
          phases: [{ label: 'Wasm query', startMs: 0, durationMs }], status: error ? 'Error' : 'OK',
          requestBody: sql, responseBody, error,
        }])
      },
      show(decision, rows) {
        resetResult()
        mode = ''
        title = 'GIG–LHR fare · ' + decision
        result = { transaction: decision, columns: ['Read', 'Fare (EUR)'], rows: rows.map(([label, cents]) => [label, formatFare(cents)]) }
        drawerOpen = true
      },
    })
    const trigger = document.querySelector<HTMLButtonElement>('[data-explore]')!
    const open = () => { drawerOpen = true; if (!collections && !busy && !setup) void browse() }
    const fareLab = Boolean(document.querySelector('[data-fare-request]'))
    if (fareLab) navigator.serviceWorker?.addEventListener('message', serveFareRequests)
    const examples = (event: MouseEvent) => {
      const api = (event.target as Element).closest<HTMLButtonElement>('[data-fare-request]')
      if (api) { void requestFare(api.dataset.fareRequest === 'refresh'); return }
      const button = (event.target as Element).closest<HTMLButtonElement>('[data-run], [data-native-load]')
      const figure = button?.closest<HTMLElement>('[data-example]')
      if (figure && button) openExample(figure, button)
    }
    trigger.addEventListener('click', open)
    trigger.disabled = false
    const openEditor = (event: Event) => {
      event.preventDefault()
      // Let the search dialog restore focus before focusing the editor.
      requestAnimationFrame(() => void editEntry())
    }
    document.addEventListener('reddb:edit-sql', openEditor)
    if (!returning && location.hash === '#sql-editor' && document.getElementById('sql-editor')) void editEntry()
    const syncContents = () => { contentsOpen = !document.body.classList.contains('menu-closed') }
    syncContents()
    document.addEventListener('reddb:contents-state', syncContents)
    const closeConsole = () => { consoleOpen = false }
    document.addEventListener('reddb:open-contents', closeConsole)
    document.addEventListener('click', examples)
    return () => {
      clearTimeout(expiry)
      document.removeEventListener('reddb:edit-sql', openEditor)
      document.removeEventListener('reddb:contents-state', syncContents)
      unbindLab?.()
      unbindTransaction?.()
      document.removeEventListener('reddb:open-contents', closeConsole)
      trigger.removeEventListener('click', open); document.removeEventListener('click', examples)
      if (fareLab) navigator.serviceWorker?.removeEventListener('message', serveFareRequests)
    }
  })
  $effect(() => { if (consoleOpen) document.dispatchEvent(new Event('reddb:open-console')) })
  $effect(() => { document.querySelector('[data-explore]')?.setAttribute('aria-expanded', String(drawerOpen)) })
  $effect(() => { for (const button of document.querySelectorAll<HTMLButtonElement>('[data-run], [data-fare-request], [data-native-load], [data-route-lab] button')) button.disabled = busy })
</script>

{#snippet outcomeFilter()}
  <label class={label()}>Status <select class={select({ size: 'sm', class: 'w-auto max-w-full' })} bind:value={outcome}>
    <option value="all">All queries</option><option value="OK">Successful</option><option value="Error">Failed</option>
  </select></label>
{/snippet}
<div class="tools-edge" class:has-dock={navigation} bind:this={toolsEdge}>
<div class="panel-space" data-color-scheme="dark" class:collapsed={!consoleOpen} id="docs-console-space">
{#key panelVersion}
<DeveloperPanel class="pointer-events-auto" contained label="Developer Console" bind:open={consoleOpen} onopenchange={restoreDockFocus}
  contexts={[{ value: 'requests', label: 'Queries' }, { value: 'database', label: 'Local database' }]}>
  {#snippet contextContent({ value })}
    {#if value === 'requests'}
      <div class="query-console">
        <div class="tools-row console-controls">
          {@render outcomeFilter()}
          <span>{history.length} {history.length === 1 ? 'query' : 'queries'} this session</span>
          <Button variant="secondary" size="sm" aria-expanded={composing} onclick={() => { if (composing) composing = false; else void editEntry() }}>SQL editor</Button>
        </div>
        {#if cloudEnabled}
          <div class="cloud-ask tools-form">
            {#if connected}
              <form class="tools-row" onsubmit={event => { event.preventDefault(); void ask() }}>
                <Input size="sm" aria-label="Ask RedDB" placeholder="Ask about your local sample" bind:value={question} disabled={busy} maxlength={2000} />
                <Button type="submit" size="sm" disabled={busy || !question.trim()}>Ask RedDB</Button>
                <Button type="button" variant="secondary" size="sm" disabled={busy} onclick={() => disconnect()}>Disconnect AI</Button>
              </form>
            {:else}
              <div class="tools-row">
                <Button size="sm" disabled={busy} onclick={login}>Sign in to RedDB Cloud</Button>
                <span>Sign-in requests a one-hour AI key and creates the local sample if needed. Commit pending changes before leaving.</span>
              </div>
            {/if}
            <p>ASK sends your question, relevant schema and selected rows to Cloud AI.</p>
            {#if cloudNote}<p role="status">{cloudNote}</p>{/if}
            {#if cloudError}<p class="tool-error" role="alert">{cloudError}</p>{/if}
            {#if answer}
              <p role="status">{answer.answer}</p>
              <details><summary>Execution and sources</summary><pre>{answer.trace}</pre></details>
            {/if}
          </div>
        {/if}
        {#if composing && !CodeField}
          {#if editorUnavailable}
            <p role="alert">Could not load the SQL editor. Reopen it to retry.</p>
          {:else}
            <div class="tools-form"><Skeleton shape="rectangle" label="Loading SQL editor" /></div>
          {/if}
        {:else if composing && CodeField}
          <!-- svelte-ignore a11y_no_noninteractive_element_interactions: the form delegates Ctrl+Enter from the native SQL textbox. -->
          <form class="tools-form" bind:this={editor} onsubmit={e => {
            e.preventDefault()
            if (!busy && sql.trim()) { title = 'Query result'; void execute(false, acceptsParameters ? parameters : '') }
          }} onkeydown={e => {
            if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') { e.preventDefault(); e.currentTarget.requestSubmit() }
          }}>
            <CodeField label="SQL editor" bind:value={sql} language="sql" gutter rows={2}
              onvaluechange={() => { if (isFlightMode(mode) || ['graph', 'documents', 'kv'].includes(mode)) mode = '' }}/>
            {#if acceptsParameters}
              <label class={label()}>Parameters (JSON array)
                <Input size="sm" bind:value={parameters} placeholder='[1, "Lisbon"]' maxlength={10000} />
              </label>
            {/if}
            <div class="tools-row">{#if mode === 'route-lab'}<span>Private graph · direct fare {directCents} cents</span>
              {:else if mode}<span>{mode}</span><Button type="button" size="sm" variant="secondary" onclick={() => mode = ''}>Switch to SQL</Button>{/if}
              <Button type="submit" size="sm" disabled={busy || !sql.trim()}>Run query</Button></div>
          </form>
        {/if}
        {#if storageNote}<p role="status">{storageNote}</p>{/if}
        <div class="query-history">
          <DeveloperRequestInspector requests={shown} onrequestschange={() => save([])}>
            {#snippet requestActions(request)}{#if (request as Entry).mode !== 'fare-transaction'}<Button size="sm" variant="secondary" onclick={() => editEntry(request)}>Edit query</Button>{/if}{/snippet}
          </DeveloperRequestInspector>
        </div>
      </div>
    {:else}<DocsDatabase bind:busy changed={(deleted, last) => {
      if (connected && !engine.cloudConnected()) void disconnect()
      parameters = ''; resetResult(deleted, last); showInline()
    }} openExplorer={() => { drawerOpen = true; void browse() }}/>{/if}
  {/snippet}
</DeveloperPanel>
{/key}
</div>
{#if navigation}
  <div class="docs-dock" data-density="comfortable">
    <BottomNavigation label={navigation.label} currentId={navigation.currentId} items={[
      { id: 'contents', label: 'Contents', icon: List, expanded: contentsOpen, onselect: () => document.dispatchEvent(new Event('reddb:toggle-contents')) },
      ...dockLinks,
      { id: 'console', label: 'Console', icon: Terminal, expanded: consoleOpen, controls: 'docs-console-space', onselect: toggleConsole },
    ]}/>
  </div>
{/if}
</div>
<DocsExplorer bind:open={drawerOpen} {result} {edges} {title} {error} {busy} {collections} {setup} {progress} {confirmSetup}
  closed={() => { if (!busy) { setup = undefined; error = '' } }}
  bind:mode bind:source bind:target {airports} {cityCountries} {browse} {inspect} {inspectNative} {viewQuery} edit={() => editEntry()} rerun={() => execute()}/>
