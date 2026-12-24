<script lang="ts">
  import { AlertDialog, Button, FileInput } from '@reddb-io/design-system/base'
  import { label, select } from '@reddb-io/design-system/base/recipes'
  import * as engine from './docs-engine'
  let { busy = $bindable(false), changed, openExplorer }: {
    busy: boolean; changed: (deleted?: string, lastFile?: boolean) => void; openExplorer: () => void
  } = $props()
  let name = $state(engine.databaseName()), names = $state<string[]>([])
  let message = $state(''), error = $state(''), deleting = $state(false)
  let upload = $state<FileList | null>(null)
  let stats = $state<ReturnType<typeof engine.databaseStats>>()
  async function refresh() {
    names = await engine.files()
    name = names.includes(engine.databaseName()) ? engine.databaseName() : ''
    stats = name ? engine.databaseStats(name) : undefined
    // The file may disappear while another tab removes it. The await block reports the error.
    stats?.catch(() => {})
  }
  $effect(() => { if (!busy) void refresh().catch(e => error = e.message) })
  async function action(fn: () => Promise<void>, success: string, switched = false, deleted?: string) {
    if (busy) return
    busy = true; error = ''; message = ''
    try {
      await fn()
      await refresh()
      if (switched) changed(deleted, names.length === 0)
      if (success) message = success
    } catch (e) { error = e instanceof Error ? e.message : String(e) }
    finally { name = engine.databaseName(); busy = false }
  }
  async function download() {
    const data = await engine.backup()
    const link = document.createElement('a')
    const url = URL.createObjectURL(new Blob([data.slice().buffer], { type: 'application/octet-stream' }))
    link.href = url; link.download = engine.databaseName() + '.rdb'
    link.click()
    setTimeout(() => URL.revokeObjectURL(url), 1000)
  }
  async function persist() {
    message = await navigator.storage.persist()
      ? 'Persistent storage granted. Keep a backup of important data.'
      : 'The browser did not grant persistent storage. Download a backup to keep your data.'
  }
</script>
<div class="db-tools">
  <dl class="db-stats">
    <div><dt>Engine</dt><dd>RedDB Browser</dd></div>
    <div><dt>Local files</dt><dd>{names.length}</dd></div>
    {#if name && stats}
      {#await stats}<div><dt>Database statistics</dt><dd>Reading…</dd></div>
      {:then info}
        <div><dt>Data file</dt><dd title={info.bytes + ' bytes'}>{(info.bytes / 1048576).toLocaleString(undefined, { maximumFractionDigits: 2 })} MiB</dd></div>
        <div><dt>User collections</dt><dd>{#if info.collections !== undefined}{info.collections}{:else}<Button size="sm" onclick={() => action(() => engine.selectFile(name), 'Database opened.', true)}>Connect to count</Button>{/if}</dd></div>
      {:catch failure}<div><dt>Database statistics</dt><dd>{failure.message}</dd></div>{/await}
    {/if}
  </dl>
  <div class="tools-row">
    <Button disabled={busy} onclick={() => action(engine.createEmpty, 'Empty database opened.', true)}>New empty database</Button>
    <Button variant="secondary" disabled={busy} onclick={openExplorer}>Open Data Explorer</Button>
    {#if names.length}<label class={label()}>Database <select class={select({ size: 'sm', class: 'w-auto max-w-full' })} value={name} disabled={busy} onchange={e => { const selected = e.currentTarget.value; if (selected) void action(() => engine.selectFile(selected), 'Database opened.', true) }}>
      <option value="" disabled>Select a file</option>{#each names as file}<option value={file}>{file}</option>{/each}
    </select></label>{/if}
    <Button variant="secondary" disabled={busy || !name} onclick={() => action(download, 'Backup downloaded.')}>Download backup</Button>
    {#if name}
      <Button variant="secondary" disabled={busy} onclick={() => action(engine.closeFile, 'Database closed.', true)}>Close database</Button>
      {#if typeof navigator.storage?.persist === 'function'}
        <Button variant="secondary" disabled={busy} onclick={() => action(persist, '')}>Request persistent storage</Button>
      {/if}
    {/if}
    <Button variant="secondary" icon="trash" disabled={busy || !name} onclick={() => deleting = true}>Delete database</Button>
  </div>
  {#if name}<p>Use COMMIT or ROLLBACK before closing or switching files. Your database stays in this browser profile.</p>{/if}
  <FileInput label="Restore backup as a new database" accept=".rdb" bind:files={upload} disabled={busy} onfileschange={files => {
    const file = files?.[0]
    upload = null
    if (file) void action(() => engine.restore(file), 'Backup restored as a separate database.', true)
  }} />
  {#if message}<p role="status">{message}</p>{/if}
  {#if error}<p class="tool-error" role="alert">{error}</p>{/if}
  <AlertDialog bind:open={deleting} title="Delete local database?" description={'Permanently remove ' + name + '.rdb from this browser and clear ' + (names.length === 1 ? 'this tab’s query history.' : 'its queries from this tab’s history.')} confirmLabel="Delete file" onconfirm={() => action(() => engine.deleteFile(name), 'Database deleted.', true, name)}/>
</div>
