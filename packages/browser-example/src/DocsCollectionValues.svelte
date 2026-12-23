<script lang="ts">
  import { Skeleton } from '@reddb-io/design-system/base'
  import { label, select } from '@reddb-io/design-system/base/recipes'
  import DescriptionList from '../../../vendor/ds/kits/base/src/DescriptionList.svelte'
  import type { Rows } from './docs-graph'

  let { result, view }: { result: Rows; view: 'documents' | 'kv' } = $props()
  let index = $state(0)
  const display = (value: unknown) => typeof value === 'object' ? JSON.stringify(value) : String(value)
</script>
{#if !result.rows.length}
  <p class="tool-message">This collection is empty.</p>
{:else if view === 'kv'}
  <DescriptionList gap="sm" aria-label="Key–value entries"
    items={result.rows.map(([key, value]) => ({ term: display(key), detail: display(value) }))}/>
{:else}
  <div class="tools-row tools-form"><label class={label()}>Document <select class={select({ size: 'sm', class: 'w-auto max-w-full' })} aria-label="Document" bind:value={index}>
    {#each result.rows as row, i}<option value={i}>{row.length > 1 ? display(row[0]) : 'Document ' + (i + 1)}</option>{/each}
  </select></label></div>
  {#await import('../../../vendor/ds/kits/data/src/JsonTree.svelte')}
    <Skeleton shape="document" label="Loading document" />
  {:then tree}
    {#key index}<tree.default label="Document fields" value={result.rows[index]?.at(-1)}/>{/key}
  {:catch error}<p role="alert">{String(error)}</p>{/await}
{/if}
