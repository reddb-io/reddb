<script lang="ts">
  import { MediaQuery } from 'svelte/reactivity'
  import { Button, Kbd } from '@reddb-io/design-system/base'
  import { isEventFromModal, searchChoices, type CollectionSearch } from '@reddb-io/design-system/base/interaction'
  import { CommandPalette, type CommandPaletteCommand } from '@reddb-io/design-system/app'

  let { lookup }: { lookup: CollectionSearch<CommandPaletteCommand> } = $props()
  const root = new URL(document.body.dataset.root!, document.baseURI)
  const narrow = new MediaQuery('(max-width: 42rem)')
  const modifier = /Mac|iPhone|iPad/.test(navigator.platform) ? 'Cmd' : 'Ctrl'
  let open = $state(false)
  const empty = 'No matching sections. Try a type, command or topic.'
  let message = $state(empty)
  const shortcuts = [
    { id: 'guide/getting-started/', label: 'Getting started', keywords: ['quickstart'] },
    { id: 'guide/collection-models/', label: 'Collection models' },
    { id: 'guide/queues/', label: 'Queues' },
    { id: 'reference/', label: 'Queries', keywords: ['SQL', 'RQL'] },
    { id: 'lab/#sql-editor', label: 'Open SQL editor', keywords: ['playground', 'local database', 'developer console'] },
    { id: 'lab/rest/', label: 'Local REST API' },
    { id: 'lab/route-selection/', label: 'Explore route selection' },
  ]

  function show() {
    document.dispatchEvent(new Event('reddb:open-search'))
    open = true
  }

  function shortcut(event: KeyboardEvent) {
    if (event.defaultPrevented || event.isComposing || event.altKey || event.shiftKey || isEventFromModal(event)) return
    const target = event.composedPath()[0]
    if (target instanceof HTMLElement && (target.isContentEditable || target.matches('input, textarea, select'))) return
    const modified = event.ctrlKey || event.metaKey
    if (modified ? event.key.toLowerCase() !== 'k' : event.key !== '/') return
    event.preventDefault()
    show()
  }

  function navigate({ id }: CommandPaletteCommand) {
    // Keep the current article and its open database when the reader is mounted.
    if (id === 'lab/#sql-editor' && !document.dispatchEvent(new Event('reddb:edit-sql', { cancelable: true }))) return
    const destination = new URL(id, root)
    if (destination.href.startsWith(root.href)) location.assign(destination)
  }

  let headings: CommandPaletteCommand[] | undefined
  async function search(query: string, signal: AbortSignal) {
    message = empty
    if (!query) return shortcuts.slice(0, 5)
    const term = query.slice(0, 256).replace(/^how (?:to|do I|can I)\s+/i, '').replace(/\?$/, '').trim()
    if (!term) return []
    const quick = searchChoices(shortcuts, term)
    function combine(hits: readonly CommandPaletteCommand[]) {
      return [...quick, ...hits.filter(hit => !quick.some(item => item.id === hit.id))].slice(0, 12)
    }
    try {
      const hits = await lookup(term, signal)
      if (signal.aborted) return []
      if (hits.length || quick.length) return combine(hits)
    } catch {
      if (signal.aborted) return []
      message = 'Full-text search is unavailable. Try a section heading.'
    }
    // A small list of headings keeps navigation available without the Wasm index.
    try {
      if (!headings) {
        const response = await fetch(new URL('search-headings.json', root), { signal })
        if (!response.ok) throw Error()
        headings = await response.json() as CommandPaletteCommand[]
      }
      return combine(searchChoices(headings, term))
    } catch {
      if (!signal.aborted) message = 'Search is unavailable. Check your connection and try again.'
      return quick
    }
  }
</script>

<svelte:window onkeydown={shortcut}/>
<Button icon="search" size="md" aria-label="Search docs" aria-haspopup="dialog" aria-expanded={open}
  aria-keyshortcuts="Control+k Meta+k /" onclick={show}>
  {#if !narrow.current}Search docs <Kbd keys={[modifier, 'K']} size="xs" aria-hidden="true"/>{/if}
</Button>
<CommandPalette presentation="dialog" contentLabel="Search documentation" label="Search terms"
  placeholder="Try CREATE TABLE, queues or GeoPoint" emptyLabel={message}
  searchCommands={search} bind:open onselect={navigate}/>
