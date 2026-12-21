<script module lang="ts">
  export type { VirtualListSize } from "./virtual-list.variants";
</script>

<script lang="ts" generics="T">
  import type { VirtualListContract } from "./core/contracts/virtuallist";
  import { tick } from "svelte";
  import type { Snippet } from "svelte";
  import { Alert, Button, ContentState, collectionView } from "@reddb-io/design-system/base";
  import { loadingSpinner, scrollShadow as castScrollShadow } from "@reddb-io/design-system/base/recipes";
  import { virtualRange, virtualKeys } from "./virtual-list";
  import { virtualList, virtualListUnit } from "./virtual-list.variants";

  interface Props extends VirtualListContract<T> {
    /** Content for one fixed-height row. Keep its controls within the declared height. */
    children: Snippet<[T, number]>;
    /** Called when the person retries after a failed load. */
    onretry?: () => void;
    /** Extra classes on the scroll region. */
    class?: string;
  }
  let { label, items, rowKey, rowUnits = 2, size, unit: unitOverride, visibleRows = 6, fill = false, scrollShadow = false, overscan = 2, children,
    emptyLabel = "No items.", state: collectionState, errorMessage = "Could not load items.", retryLabel = "Retry",
    loadingRows = 5, onretry, class: className }: Props = $props();
  // The scroll region stays; only its rows follow the state.
  const view = $derived(collectionView(collectionState, items.length));
  const styles = $derived(virtualList({ size }));
  const unitRole = $derived(virtualListUnit(size, unitOverride));
  // The refresh draws LoadingIndicator's spinner from its classes alone, so the
  // list carries none of the indicator's other shapes.
  const spinner = loadingSpinner({ size: "sm", labelHidden: true });
  let root = $state<HTMLDivElement>();
  let unit = $state(0);
  // The measured viewport, when the list fills its parent.
  let viewport = $state(0);
  let top = $state(0);
  let focused = $state<string>();
  const keys = $derived(virtualKeys(items,rowKey,rowUnits,visibleRows));
  const height = $derived((unit || 32) * rowUnits);
  const range = $derived(virtualRange(items.length, height, fill && viewport ? viewport : height * visibleRows, top, overscan));
  const indices = $derived.by(() => {
    const result = Array.from({ length: range.end - range.start }, (_, i) => range.start + i);
    const pinned = focused === undefined ? -1 : keys.indexOf(focused);
    if (pinned >= 0 && !result.includes(pinned)) result.push(pinned);
    return result.sort((a,b) => a-b);
  });
  $effect(() => {
    if (root && Math.abs(root.scrollTop - range.top) > 1) root.scrollTop = range.top;
    if (focused !== undefined && !keys.includes(focused)) { focused = undefined; void tick().then(() => root?.focus()); }
  });
  const rowHeight = $derived(`calc(var(--reddb-spatial-${unitRole}) * ${rowUnits})`);
</script>

{#if view.stale}<Alert tone="danger">{errorMessage}{#if onretry} <Button size="sm" variant="secondary" onclick={onretry}>{retryLabel}</Button>{/if}</Alert>{/if}
<!-- svelte-ignore a11y_no_noninteractive_tabindex (The named native scroll region must be reachable for keyboard scrolling.) -->
<div bind:this={root} data-virtual-list data-state={collectionState ?? "ready"} aria-busy={view.busy ? "true" : undefined} class={styles.root({ class: className })} role="region" aria-label={label} tabindex="0"
  style:height={fill ? undefined : `calc(var(--reddb-spatial-${unitRole}) * ${rowUnits * visibleRows})`}
  style:--reddb-scroll-shadow-range={scrollShadow ? rowHeight : undefined}
  {@attach scrollShadow && castScrollShadow}
  bind:clientHeight={viewport}
  onscroll={(event) => top = event.currentTarget.scrollTop}
  onfocusin={(event) => { const row = (event.target as HTMLElement).closest<HTMLElement>("[data-virtual-key]"); focused = row?.dataset.virtualKey; }}
  onfocusout={(event) => { if (!event.currentTarget.contains(event.relatedTarget as Node | null)) focused = undefined; }}>
  <span aria-hidden="true" class={styles.probe()} style:height={`var(--reddb-spatial-${unitRole})`} bind:clientHeight={unit}></span>
  {#if scrollShadow}<span aria-hidden="true" class={styles.shade()}><span class={styles.caster()}></span></span>{/if}
  {#if collectionState === "refreshing" && !view.placeholder}<div class={styles.status()}><div class={spinner.root({ class: styles.indicator() })} data-loading-indicator="true" role="status" aria-live="polite" aria-busy="true"><svg class={spinner.spinner()} viewBox="0 0 24 24" aria-hidden="true" data-loading-variant="spinner"><circle class={spinner.track()} cx="12" cy="12" r="9" stroke-width="3" /><path class={spinner.head()} d="M21 12a9 9 0 0 0-9-9" stroke-width="3" stroke-linecap="round" /></svg> <span class={spinner.label()}>Refreshing</span></div></div>{/if}
  {#if view.placeholder === "loading" || view.placeholder === "error"}
    <ContentState state={view.placeholder} {label} {errorMessage} {retryLabel} {onretry} shape="list" rows={loadingRows}>
      <span></span>
    </ContentState>
  {:else if items.length && view.placeholder !== "empty"}
    <ul class={styles.list()} aria-label={label}>
      {#each indices as index (keys[index])}
        {@const previous = indices.indexOf(index) === 0 ? -1 : indices[indices.indexOf(index) - 1]!}
        {#if index > previous + 1}<li role="presentation" aria-hidden="true" style:height={`calc(${rowHeight} * ${index - previous - 1})`}></li>{/if}
        <li class={styles.row()} style:height={rowHeight} aria-posinset={index + 1} aria-setsize={items.length} data-virtual-key={keys[index]}>
          {@render children(items[index]!, index)}
        </li>
      {/each}
      {#if (indices.at(-1) ?? -1) < items.length - 1}<li role="presentation" aria-hidden="true" style:height={`calc(${rowHeight} * ${items.length - (indices.at(-1) ?? -1) - 1})`}></li>{/if}
    </ul>
  {:else}<p class={styles.empty()}>{emptyLabel}</p>{/if}
</div>
