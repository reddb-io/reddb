<!--
  Connected Dumbbell comparative chart (before vs after benchmarks, migrations, A/B deltas) (ADR 0065).
  Displays directional deltas, focus dimming, and frosted hover tooltips.
-->
<script module lang="ts">
  export type { DumbbellItem } from "./core/dense-charts";
</script>

<script lang="ts">
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";
  import { dumbbellDomain, formatCompactNumber, type DumbbellItem } from "./core/dense-charts";
  import { projectValue, type CompactUnit } from "./viz-core";

  export interface Props {
    /** Paired before/after items compared along a shared numeric axis. */
    items: readonly DumbbellItem[];
    /** Accessible chart description. */
    label?: string;
    /** Legend label for the baseline (`before`) dot. */
    beforeLabel?: string;
    /** Legend label for the comparison (`after`) dot. */
    afterLabel?: string;
    /** Whether lower values represent improvement (e.g. latency `true`, throughput `false`). */
    lowerIsBetter?: boolean;
    /** Formatting unit for values (`"number"`, `"bytes"`, `"duration-ms"`, `"percent"`). */
    unit?: CompactUnit;
    /** Optional custom value formatter overriding `unit`. */
    format?: (value: number) => string;
    /** Additional classes merged onto the root figure. */
    class?: string;
  }

  const {
    items,
    label = "Before vs after comparison",
    beforeLabel = "Before",
    afterLabel = "After",
    lowerIsBetter = false,
    unit = "number",
    format,
    class: className = "",
  }: Props = $props();

  const fmt = $derived(format ?? ((v: number) => formatCompactNumber(v, unit)));
  const dom = $derived(dumbbellDomain(items));
  let containerEl = $state<HTMLElement>();
  let hovered = $state<{ item: DumbbellItem; x: number; y: number; w: number; h: number } | null>(null);

  function isImproved(item: DumbbellItem): boolean {
    return lowerIsBetter ? item.after <= item.before : item.after >= item.before;
  }

  const tooltip = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hovered) return null;
    const item = hovered.item;
    const delta = item.after - item.before;
    const pct = Math.abs(item.before) > 1e-9 ? (delta / Math.abs(item.before)) * 100 : null;
    const toneColor = isImproved(item) ? "var(--reddb-color-feedback-success-fill)" : "var(--reddb-color-feedback-danger-fill)";
    return {
      x: hovered.x,
      y: hovered.y,
      containerWidth: hovered.w,
      containerHeight: hovered.h,
      title: item.label,
      subtitle: pct !== null ? `${delta >= 0 ? "+" : ""}${fmt(delta)} (${pct >= 0 ? "+" : ""}${pct.toFixed(1)}%)` : undefined,
      items: [
        { id: "before", label: beforeLabel, value: fmt(item.before), color: "var(--reddb-color-ink-muted)" },
        { id: "after", label: afterLabel, value: fmt(item.after), color: toneColor },
      ],
    };
  });

  function onRowMove(event: PointerEvent, item: DumbbellItem): void {
    const rect = containerEl?.getBoundingClientRect();
    if (!rect) return;
    hovered = {
      item,
      x: event.clientX - rect.left,
      y: event.clientY - rect.top,
      w: rect.width,
      h: rect.height,
    };
  }
</script>

<figure
  bind:this={containerEl}
  data-ds-chart
  data-chart-kind="dumbbell-chart"
  aria-label={label}
  class={`relative m-0 flex w-full min-w-0 flex-col gap-[var(--reddb-spatial-gap-md)] ${className}`}
  onpointerleave={() => (hovered = null)}
>
  <div class="flex flex-wrap items-center gap-[var(--reddb-spatial-layout-gap-sm)] text-caption text-ink-muted">
    <span class="inline-flex items-center gap-1.5"><span class="inline-block size-2.5 rounded-full border-2 border-ink-muted bg-background"></span>{beforeLabel}</span>
    <span class="inline-flex items-center gap-1.5"><span class="inline-block size-2.5 rounded-full bg-feedback-success-fill"></span>{afterLabel} (improved)</span>
    <span class="inline-flex items-center gap-1.5"><span class="inline-block size-2.5 rounded-full bg-feedback-danger-fill"></span>{afterLabel} (regressed)</span>
  </div>
  {#each items as item (item.id)}
    {@const pBefore = projectValue(item.before, dom, 4, 96)}
    {@const pAfter = projectValue(item.after, dom, 4, 96)}
    {@const left = Math.min(pBefore, pAfter)}
    {@const span = Math.max(0.5, Math.abs(pAfter - pBefore))}
    {@const improved = isImproved(item)}
    {@const toneColor = improved ? "var(--reddb-color-feedback-success-fill)" : "var(--reddb-color-feedback-danger-fill)"}
    {@const pct = Math.abs(item.before) > 1e-9 ? ((item.after - item.before) / Math.abs(item.before)) * 100 : null}
    {@const dimmed = hovered !== null && hovered.item.id !== item.id}
    <!-- svelte-ignore a11y_no_static_element_interactions -->
    <div
      data-dumbbell-row={item.id}
      style:opacity={dimmed ? 0.38 : 1}
      class="grid grid-cols-[minmax(100px,148px)_1fr_68px] items-center gap-2.5 min-w-0 transition-opacity duration-[var(--reddb-motion-press-duration)]"
      onpointerenter={(e) => onRowMove(e, item)}
      onpointermove={(e) => onRowMove(e, item)}
    >
      <span class="truncate text-caption font-medium text-foreground">{item.label}</span>
      <div class="relative h-[var(--reddb-spatial-control-height-sm)] w-full">
        <div class="absolute inset-x-0 top-1/2 h-px -translate-y-1/2 bg-muted"></div>
        <div
          class="absolute top-1/2 h-0.5 -translate-y-1/2 rounded-full"
          style:left={`${left}%`}
          style:width={`${span}%`}
          style:background={toneColor}
        ></div>
        <span
          class="absolute top-1/2 size-2.5 -translate-x-1/2 -translate-y-1/2 rounded-full border-2 border-ink-muted bg-background"
          style:left={`${pBefore}%`}
        ></span>
        <span
          class="absolute top-1/2 size-3 -translate-x-1/2 -translate-y-1/2 rounded-full border-2 border-background"
          style:left={`${pAfter}%`}
          style:background={toneColor}
        ></span>
      </div>
      <span class="text-right font-code text-caption font-medium numeric text-foreground">
        {#if pct !== null}{pct >= 0 ? "+" : ""}{pct.toFixed(1)}%{:else}{fmt(item.after)}{/if}
      </span>
    </div>
  {/each}
  <ChartHoverTooltip payload={tooltip} />
</figure>
