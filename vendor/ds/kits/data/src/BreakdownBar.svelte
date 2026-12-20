<script module lang="ts">
  export * from "./core/breakdown-bar";
</script>

<script lang="ts">
  import { type BreakdownItem, breakdownItems } from "./core/breakdown-bar";
  import type { BreakdownBarContract } from "./core/contracts/breakdownbar";
  import { quietControl } from "@reddb-io/design-system/base";
  import { formatChartNumber, type ChartNumberFormat } from "./chart";
  import { breakdownBar } from "./breakdown-bar.variants";

  interface Props extends BreakdownBarContract {
    /** Called when a group is selected or cleared, for application-owned drill-down. */
    onselectedchange?: (id: string | null) => void;
    /** Extra classes merged on the composition. */
    class?: string;
  }
  let { label, items, format = formatChartNumber, selected = $bindable(null), onselectedchange, size = "sm", class: className = "" }: Props = $props();
  const s = $derived(breakdownBar({ size }));
  const resolved = $derived(breakdownItems(items));
  const active = $derived(resolved.some(item => item.id === selected) ? selected : null);
  const total = $derived(resolved.reduce((sum, item) => sum + item.value, 0));
  function choose(id: string | null): void {
    selected = id === active ? null : id;
    onselectedchange?.(selected);
  }
</script>

<div data-breakdown-bar data-size={size} class={s.root({ class: className })}>
  <div role="img" aria-label={`${label}: ${format(total)} total. ${resolved.map(item => `${item.label} ${(item.fraction * 100).toFixed(1)}%`).join(", ")}`}
    data-breakdown-segments class={s.track()}>
    {#each resolved.filter(item => item.value > 0) as item (item.id)}
      <span data-breakdown-segment={item.id} aria-hidden="true" class={s.segment()}
        style:width={`${item.fraction * 100}%`} style:background={item.paint} style:opacity={active && active !== item.id ? 0.35 : 1}></span>
    {/each}
  </div>
  <div role="group" aria-label={`${label} groups`} class={s.legend()}>
    {#each resolved as item (item.id)}
      <button type="button" aria-pressed={active === item.id} data-breakdown-group={item.id}
        class={quietControl({ ink: "foreground", class: s.group() })}
        onclick={() => choose(item.id)}>
        <span aria-hidden="true" class={s.swatch()} style:background={item.paint}></span>
        {item.label}<span class={s.amount()}>{format(item.value)}</span>
      </button>
    {/each}
    {#if active}<button type="button" class={quietControl({ class: s.group({ class: s.clear() }) })} onclick={() => choose(null)}>Show all groups</button>{/if}
    {#if total === 0}<p class={s.empty()}>No contribution in this period.</p>{/if}
  </div>
</div>
