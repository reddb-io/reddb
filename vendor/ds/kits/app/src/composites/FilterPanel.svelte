<script lang="ts">
  import { type Snippet } from "svelte";
  import type { FilterPanelContract } from "../core/contracts/filterpanel";
  import SidebarPanel from "./SidebarPanel.svelte";
  import CategoryFilter from "./CategoryFilter.svelte";
  interface Props extends FilterPanelContract {
    /** Fixed search field above the choices. */
    search?: Snippet;
    /** Persistent count, reset and other commands. */
    footer?: Snippet;
    /** Reports all checked values by group. */
    onvaluechange?: (value: Record<string, string[]>) => void;
    /** Additional root classes. */
    class?: string;
  }
  let { title, groups, value = $bindable(), resizable = false, search, footer, onvaluechange, class: extra }: Props = $props();
  let local = $state<Record<string, string[]>>({});
  const active = $derived(value ?? local);
</script>

<SidebarPanel {title} titleHidden {resizable} controls={search} {footer} class={extra}>
  {#each groups as group (group.key)}
    <CategoryFilter collapsible legend={group.legend} options={group.options} value={active[group.key] ?? []}
      onvaluechange={next => { local = { ...active, [group.key]: next }; if (value !== undefined) value = local; onvaluechange?.(local); }} />
  {/each}
</SidebarPanel>
