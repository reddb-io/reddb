<script lang="ts">
  import Button from '../vendor/docs-ds/kits/base/dist/src/Button.svelte'
  import AlertDialog from '../vendor/docs-ds/kits/base/dist/src/AlertDialog.svelte'
  import * as engine from './docs-engine'
  let { busy = $bindable(false), changed, openExplorer }: {
    busy: boolean; changed: (deleted?: string, lastFile?: boolean) => void; openExplorer: () => void
  } = $props()
  let name = $state(engine.databaseName()), names = $state<string[]>([])
  let message = $state(''), error = $state(''), deleting = $state(false)
  let upload: HTMLInputElement
  async function refresh() {
    names = await engine.files()
    name = names.includes(engine.databaseName()) ? engine.databaseName() : ''
  }
  $effect(() => { if (!busy) void refresh().catch(e => error = e.message) })
  async function action(fn: () => Promise<void>, success: string, switched = false, deleted?: string) {
    if (busy) return
    busy = true; error = ''; message = ''
    try {
      await fn()
      await refresh()
      if (switched) changed(deleted, names.length === 0)
      message = success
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
</script>
<div class="db-tools">
  <h3>Local database</h3>
  <p>Selected file: <strong>{name ? name + '.rdb' : 'None'}</strong></p>
  <div class="tools-row">
    {#if !name}<Button disabled={busy} onclick={openExplorer}>Open Data Explorer</Button>{/if}
    {#if names.length}<label>Database <select value={name} disabled={busy} onchange={e => { const selected = e.currentTarget.value; if (selected) void action(() => engine.selectFile(selected), 'Database opened.', true) }}>
      <option value="" disabled>Select a file</option>{#each names as file}<option value={file}>{file}</option>{/each}
    </select></label>{/if}
    <Button variant="secondary" disabled={busy || !name} onclick={() => action(download, 'Backup downloaded.')}>Download backup</Button>
    <Button variant="secondary" disabled={busy || !name} onclick={() => deleting = true}>Delete database</Button>
  </div>
  <label>Restore backup as a new database
    <input type="file" accept=".rdb" bind:this={upload} disabled={busy} onchange={() => {
      const file = upload.files?.[0]; upload.value = ''
      if (file) void action(() => engine.restore(file), 'Backup restored as a separate database.', true)
    }}>
  </label>
  {#if message}<p role="status">{message}</p>{/if}
  {#if error}<p class="tool-error" role="alert">{error}</p>{/if}
  <AlertDialog bind:open={deleting} title="Delete local database?" description={'Permanently remove ' + name + '.rdb from this browser and clear ' + (names.length === 1 ? 'this tab’s query history.' : 'its queries from this tab’s history.')} confirmLabel="Delete file" onconfirm={() => action(() => engine.deleteFile(name), 'Database deleted.', true, name)}/>
</div>
