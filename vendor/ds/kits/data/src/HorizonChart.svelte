<!--
  Ultra-dense Horizon Chart (ADR 0065).
  Folds high-range metrics into stacked overlapping color bands inside compact
  28-36px rows so 8-24 telemetry series fit cleanly on one screen.
-->
<script module lang="ts">
  export type { HorizonSeries } from "./core/dense-charts";
</script>

<script lang="ts">
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";
  import {
    buildHorizonBandPaths,
    formatCompactNumber,
    seriesColor,
    type HorizonSeries,
  } from "./core/dense-charts";
  import type { CompactUnit } from "./viz-core";
  import { useVizSync } from "./viz-sync";

  export interface Props {
    /** Compact telemetry series stacked vertically as horizon strips. */
    series: readonly HorizonSeries[];
    /** Accessible description of the horizon stack. */
    label?: string;
    /** Number of folded intensity bands per strip (defaults to `3`). */
    bands?: number;
    /** Height of each strip in pixels (defaults to `30`). */
    bandHeight?: number;
    /** Formatting unit for values (`"number"`, `"bytes"`, `"duration-ms"`, `"percent"`). */
    unit?: CompactUnit;
    /** Optional custom value formatter overriding `unit`. */
    format?: (value: number) => string;
    /** Additional classes merged onto the root figure. */
    class?: string;
  }

  const {
    series,
    label = "Horizon telemetry",
    bands = 3,
    bandHeight = 30,
    unit = "number",
    format,
    class: className = "",
  }: Props = $props();

  const fmt = $derived(format ?? ((v: number) => formatCompactNumber(v, unit)));
  const STRIP_W = 360;
  let containerEl = $state<HTMLElement>();
  let hovered = $state<{ seriesId: string; idx: number; x: number; y: number; w: number; h: number } | null>(null);

  const sync = useVizSync();
  let syncIdx = $state<number | null>(null);
  $effect(() => {
    if (!sync) return;
    return sync.subscribe((snap) => {
      syncIdx = snap.hoverX !== null ? Math.round(snap.hoverX) : null;
    });
  });

  const activeIdx = $derived(hovered?.idx ?? syncIdx);
  const globalMax = $derived(
    Math.max(1e-9, ...series.flatMap((s) => s.values.filter(Number.isFinite))),
  );

  const tooltip = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hovered) return null;
    const row = series.find((s) => s.id === hovered!.seriesId);
    if (!row) return null;
    const val = row.values[hovered.idx];
    if (val === undefined) return null;
    return {
      x: hovered.x,
      y: hovered.y,
      containerWidth: hovered.w,
      containerHeight: hovered.h,
      title: `${row.label} · ${row.labels?.[hovered.idx] ?? `#${hovered.idx + 1}`}`,
      items: [
        {
          id: row.id,
          label: "Value",
          value: fmt(val),
          color: row.color ?? seriesColor(series.indexOf(row)),
        },
      ],
    };
  });

  function onStripMove(event: PointerEvent, row: HorizonSeries): void {
    const stripRect = (event.currentTarget as HTMLElement).getBoundingClientRect();
    const rootRect = containerEl?.getBoundingClientRect();
    if (!rootRect || row.values.length === 0) return;
    const frac = Math.max(0, Math.min(1, (event.clientX - stripRect.left) / Math.max(1, stripRect.width)));
    const idx = Math.round(frac * (row.values.length - 1));
    hovered = {
      seriesId: row.id,
      idx,
      x: event.clientX - rootRect.left,
      y: event.clientY - rootRect.top,
      w: rootRect.width,
      h: rootRect.height,
    };
    sync?.setHoverX(idx, label);
  }
</script>

<figure
  bind:this={containerEl}
  data-ds-chart
  data-chart-kind="horizon-chart"
  aria-label={label}
  class={`relative m-0 flex w-full min-w-0 flex-col gap-[var(--reddb-spatial-gap-sm)] ${className}`}
  onpointerleave={() => {
    hovered = null;
    sync?.setHoverX(null, label);
  }}
>
  {#each series as row, rIdx (row.id)}
    {@const paint = row.color ?? seriesColor(rIdx)}
    {@const bandPaths = buildHorizonBandPaths(row.values, STRIP_W, bandHeight, bands, globalMax)}
    {@const curIdx = activeIdx !== null ? Math.max(0, Math.min(row.values.length - 1, activeIdx)) : row.values.length - 1}
    {@const curVal = row.values[curIdx] ?? 0}
    <div class="grid grid-cols-[minmax(96px,140px)_1fr_64px] items-center gap-[var(--reddb-spatial-gap-md)] min-w-0">
      <span class="truncate text-caption font-medium text-foreground">{row.label}</span>
      <!-- svelte-ignore a11y_no_static_element_interactions -->
      <div
        class="relative w-full overflow-hidden rounded-sm bg-elevation-sunken-surface"
        style:height={`${bandHeight}px`}
        onpointermove={(e) => onStripMove(e, row)}
      >
        <svg viewBox={`0 0 ${STRIP_W} ${bandHeight}`} preserveAspectRatio="none" class="block h-full w-full" aria-hidden="true">
          {#each bandPaths as d, bIdx}
            <path {d} fill={paint} fill-opacity={Math.min(0.95, 0.22 + bIdx * 0.26)} />
          {/each}
          {#if activeIdx !== null && row.values.length > 1}
            {@const cx = (curIdx / (row.values.length - 1)) * STRIP_W}
            <line x1={cx} x2={cx} y1="0" y2={bandHeight} stroke="var(--reddb-color-foreground)" stroke-width="1.2" stroke-opacity="0.7" />
          {/if}
        </svg>
      </div>
      <span class="text-right font-code text-caption numeric text-foreground">{fmt(curVal)}</span>
    </div>
  {/each}
  <ChartHoverTooltip payload={tooltip} />
</figure>
