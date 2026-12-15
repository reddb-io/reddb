<script lang="ts">
  import { type Snippet } from "svelte";
  import { Button, Input, Icon } from "@reddb-io/design-system/base";
  import type { FilterPanelContract } from "../core/contracts/filterpanel";
  import { filterSummary } from "../core/filter-panel";
  import { filterPanel } from "./filter-panel.variants";
  import SidebarPanel from "./SidebarPanel.svelte";
  import CategoryFilter from "./CategoryFilter.svelte";
  interface Props extends FilterPanelContract {
    /** Reports each search edit. */
    onquerychange?: (query: string) => void;
    /** Removes a criterion owned by an external field. */
    onremovecriterion?: (id: string) => void;
    /** Handles reset atomically instead of the individual change callbacks. */
    onclear?: () => void;
    /** Fixed search field above the choices. */
    search?: Snippet;
    /** Persistent count, reset and other commands. */
    footer?: Snippet;
    /** Optional destinations sharing the panel. */
    navigation?: Snippet;
    /** Optional toggle content, such as a filter icon. */
    trigger?: Snippet;
    /** Additional header commands. */
    actions?: Snippet;
    /** Insert additional fields after the named category. */
    afterGroup?: Snippet<[string]>;
    /** Reports visibility when navigation is present. */
    onopenchange?: (open: boolean) => void;
    /** Reports all checked values by group. */
    onvaluechange?: (value: Record<string, string[]>) => void;
    /** Additional root classes. */
    class?: string;
  }
  let { title, groups, value = $bindable(), resizable = false, search, footer, onvaluechange, class: extra,
    searchLabel, placeholder, query = $bindable(), onquerychange, showActive, criteria = [], onremovecriterion,
    removeLabel = "Remove", clearable, clearLabel = "Clear filters", resultLabel, onclear,
    navigation, trigger, actions, afterGroup, placement = "below", defaultOpen = false, open = $bindable(),
    onopenchange, filterLabel = "Filters", grouped, activeCount }: Props = $props();
  let local = $state<Record<string, string[]>>({});
  const active = $derived(value ?? local);
  let term = $state("");
  const text = $derived(query ?? term);
  const summary = $derived(filterSummary({ groups, activeCount, showActive, criteria }, active, text));
  const count = $derived(summary.count);
  function select(next: Record<string, string[]>) {
    local = next;
    if (value !== undefined) value = next;
    onvaluechange?.(next);
  }
  function find(next: string) {
    term = next;
    if (query !== undefined) query = next;
    onquerychange?.(next);
  }
  function reset() {
    if (onclear) {
      term = "";
      local = {};
      if (query !== undefined) query = "";
      if (value !== undefined) value = {};
      onclear();
    } else {
      if (text) find("");
      select({});
    }
  }
  const shown = $derived(!navigation || (open ?? defaultOpen));
  const contained = $derived(!!navigation && placement === "below");
  const s = $derived(filterPanel({ contained }));
  const id = $props.id();
</script>

{#snippet commands()}
  {#if navigation}
    <Button data-filter-trigger size="sm" variant="ghost" class={s.toggle()} aria-label={filterLabel + (count ? " (" + count + ")" : "")}
      aria-controls={id} aria-expanded={shown} aria-pressed={shown}
      onclick={() => { open = !shown; onopenchange?.(open); }}>
      {#if trigger}{@render trigger()}{:else}{filterLabel}{/if}
      {#if count}<span class={s.count()}>{count}</span>{/if}
    </Button>
  {/if}
  {@render actions?.()}
{/snippet}
{#snippet inputs()}
  {#if searchLabel || search || summary.tags.length || criteria.length}
    <div data-filter-controls class={s.controls({ class: s.scope() })}>
      {#if searchLabel}
        <Input type="search" aria-label={searchLabel} placeholder={placeholder ?? searchLabel}
          value={text} onvaluechange={next => find(String(next ?? ""))} />
      {/if}
      {@render search?.()}
      {#if summary.tags.length || criteria.length}
        <div data-filter-tags class={s.tags()}>
          {#each summary.tags as tag (tag.id)}
            <Button class={s.tag()} aria-label={removeLabel + " " + tag.label} disabled={tag.disabled}
              onclick={() => select(tag.remove())}>
              <span class={s.tagLabel()}>{tag.label}</span><Icon icon="x" size="text" />
            </Button>
          {/each}
          {#each criteria as item (item.id)}
            <Button class={s.tag()} aria-label={removeLabel + " " + item.label} disabled={!onremovecriterion}
              onclick={() => onremovecriterion?.(item.id)}>
              <span class={s.tagLabel()}>{item.label}</span><Icon icon="x" size="text" />
            </Button>
          {/each}
        </div>
      {/if}
    </div>
  {/if}
{/snippet}
{#snippet commandsBelow()}
  <div class={s.controls({ class: s.scope() })}>
    {#if resultLabel || clearable}
      <div class={s.summary()}>
        {#if resultLabel}<span role="status" class={s.count()}>{resultLabel}</span>{/if}
        {#if clearable}<Button variant="ghost" disabled={!count} onclick={reset}>{clearLabel}</Button>{/if}
      </div>
    {/if}
    {@render footer?.()}
  </div>
{/snippet}
{#snippet fields()}
  {#if navigation && (!shown || contained)}<div class={s.navigation()}>{@render navigation()}</div>{/if}
  {#if !contained && shown}{@render inputs()}{/if}
{/snippet}

<SidebarPanel title={navigation && shown && !contained ? filterLabel : title} titleHidden={!navigation && !actions}
  {resizable} footer={footer || clearable || resultLabel ? commandsBelow : undefined} class={extra} actions={navigation || actions ? commands : undefined} controls={navigation || search || searchLabel || showActive || criteria.length ? fields : undefined}>
  <section {id} data-filter-groups aria-label={filterLabel} hidden={!shown} class={s.body({ class: s.scope() })}>
    {#if contained}
      <div class={s.header()}>
        <div class={s.label()}>{filterLabel}{#if count}<span class={s.count()}>{count}</span>{/if}</div>
        {@render inputs()}
      </div>
    {/if}
    {#each groups as group (group.key)}
      <CategoryFilter collapsible grouped={grouped ?? !!navigation} legend={group.legend} options={group.options}
        defaultCollapsed={!!group.defaultCollapsed && !active[group.key]?.length} value={active[group.key] ?? []}
        onvaluechange={next => select({ ...active, [group.key]: next })} />
      {@render afterGroup?.(group.key)}
    {/each}
  </section>
</SidebarPanel>
