<!-- Raw numeric distributions binned by the DS and rendered by LayerChart. -->
<script module lang="ts">
  export * from "./core/histogram";
  export type { HistogramSize } from "./histogram.variants";
</script>

<script lang="ts">
  import { Skeleton } from "@reddb-io/design-system/base";
  import { tokenColor } from "@reddb-io/design-system/base/recipes";

  import { type HistogramBin, histogramBins } from "./core/histogram";
  import type { HistogramContract } from "./core/contracts/histogram";
  import { onMount } from "svelte";
  import {
    CATEGORY_AXIS_GUTTER_PX,
    CHART_ROWS,
    COMFORTABLE_CHART_RHYTHM,
    bandLabelCount,
    observeChartRhythm,
    valueAxisGutter,
  } from "./chart";
  import { chartFigure } from "./chart.variants";
  import { histogram, histogramPlotSize } from "./histogram.variants";
  import { histogramEngine } from "./chart-engines";
  import { lazyChart } from "./chart-loader.svelte";
  import type { ChartLoading } from "./chart-loading";
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";
  import { computeSummaryStats } from "./viz-core";

  interface Props extends HistogramContract {
    /** Extra classes, merged onto the chart's root `figure`. */
    class?: string;
  }

  let {
    values,
    bins = 10,
    label = "Histogram",
    format,
    series = 1, color,
    width,
    height,
    size = "lg",
    loading = "lazy",
    showMarkers = false,
    class: className = "",
  }: Props = $props();

  const FALLBACK_WIDTH = 640;
  const ROWS = $derived(CHART_ROWS[histogramPlotSize(size)]);
  const styles = histogram();
  // Space between bars, as a fraction of each bin: enough to read the bins
  // apart while the distribution still reads as one continuous shape.
  const BAND_PADDING = 0.08;
  // LayerChart's own spacing between ticks on a vertical axis.
  const COUNT_TICK_SPACING = 50;
  let box = $state<DOMRectReadOnly>();
  let rhythm = $state(COMFORTABLE_CHART_RHYTHM);
  let probe: HTMLElement;
  let figure = $state<HTMLElement>();
  const chart = lazyChart(histogramEngine, () => figure, () => loading);
  onMount(() => observeChartRhythm(probe, (next) => (rhythm = next)));

  const data = $derived(histogramBins(values, bins, format));
  const largestCount = $derived(data.reduce((largest, bin) => Math.max(largest, bin.count), 0));
  const drawingWidth = $derived(
    width ?? (box && box.width > 0 ? Math.floor(box.width) : FALLBACK_WIDTH),
  );
  const drawingHeight = $derived(height ?? Math.round(rhythm.row * ROWS));
  const padding = $derived({
    top: rhythm.inset,
    right: rhythm.inset,
    bottom: CATEGORY_AXIS_GUTTER_PX,
    left: valueAxisGutter([String(largestCount)]),
  });
  // Counts are whole: the value axis keeps only integer ticks, and the bin axis
  // only as many labels as fit across the plot without colliding.
  const countTickCount = $derived(
    Math.max(2, Math.round((drawingHeight - padding.top - padding.bottom) / COUNT_TICK_SPACING)),
  );
  const countTicks = (scale: { ticks?: (count?: number) => unknown[] }): number[] =>
    (scale.ticks?.(countTickCount) ?? []).filter(
      (tick): tick is number => typeof tick === "number" && Number.isInteger(tick),
    );
  const binTicks = $derived(
    bandLabelCount(
      data.map((bin) => bin.label),
      drawingWidth - padding.left - padding.right,
    ),
  );
  const resolvedPaint = $derived(tokenColor(color, `var(--reddb-color-series-${series})`));
  const totalCount = $derived(data.reduce((sum, bin) => sum + bin.count, 0));
  const stats = $derived(computeSummaryStats(values));
  // `x` and `y` are the pointer in the figure, where the tooltip sits; `left` and
  // `top` the drawing's origin in it, past the figure's padding.
  let hoveredBin = $state<{ index: number; x: number; y: number; left: number; top: number } | null>(null);

  const statMarkers = $derived.by(() => {
    if (!showMarkers || !stats || data.length === 0) return [];
    const minEdge = data[0]!.x0;
    const maxEdge = data[data.length - 1]!.x1;
    const span = Math.max(1e-9, maxEdge - minEdge);
    const plotW = Math.max(1, drawingWidth - padding.left - padding.right);
    const xOf = (v: number) => padding.left + Math.max(0, Math.min(1, (v - minEdge) / span)) * plotW;
    const avgX = xOf(stats.avg);
    const p95X = xOf(stats.p95);
    const close = Math.abs(p95X - avgX) < 116;
    return [
      {
        id: "avg",
        label: `avg ${format ? format(stats.avg) : stats.avg.toFixed(1)}`,
        x: avgX,
        y: padding.top + 10,
        anchor: avgX > drawingWidth * 0.72 ? "end" : "start",
        color: "var(--reddb-color-foreground)",
      },
      {
        id: "p95",
        label: `p95 ${format ? format(stats.p95) : stats.p95.toFixed(1)}`,
        x: p95X,
        y: close ? padding.top + 23 : padding.top + 10,
        anchor: p95X > drawingWidth * 0.68 ? "end" : "start",
        color: "var(--reddb-color-feedback-warning-fill)",
      },
    ];
  });

  const hoverTooltip = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hoveredBin || data.length === 0) return null;
    const bin = data[hoveredBin.index];
    if (!bin) return null;
    const cumCount = data.slice(0, hoveredBin.index + 1).reduce((s, b) => s + b.count, 0);
    const pct = totalCount > 0 ? `${((bin.count / totalCount) * 100).toFixed(1)}%` : "0%";
    const cumPct = totalCount > 0 ? `${((cumCount / totalCount) * 100).toFixed(0)}%` : "0%";
    return {
      x: hoveredBin.x,
      y: hoveredBin.y,
      containerWidth: drawingWidth,
      containerHeight: drawingHeight,
      title: bin.label,
      items: [
        {
          id: String(hoveredBin.index),
          label: label,
          value: String(bin.count),
          detail: `${pct} · cum ${cumPct}`,
          color: resolvedPaint,
        },
      ],
    };
  });

  function handleHistogramMove(event: PointerEvent): void {
    if (data.length === 0) return;
    const target = event.currentTarget as HTMLElement;
    const rect = target.getBoundingClientRect();
    const style = getComputedStyle(target);
    const x = event.clientX - rect.left;
    const y = event.clientY - rect.top;
    const left = target.clientLeft + (parseFloat(style.paddingLeft) || 0);
    const top = target.clientTop + (parseFloat(style.paddingTop) || 0);
    const plotW = Math.max(1, drawingWidth - padding.left - padding.right);
    const frac = Math.max(0, Math.min(0.9999, (x - left - padding.left) / plotW));
    const idx = Math.floor(frac * data.length);
    hoveredBin = { index: idx, x, y, left, top };
  }
</script>

<figure
  bind:this={figure}
  data-ds-chart
  aria-busy={!chart.Engine || undefined}
  data-chart-loaded={chart.Engine ? "" : undefined}
  data-chart-kind="histogram"
  data-chart-series={series}
  data-chart-width={width === undefined ? "fluid" : "fixed"}
  bind:contentRect={box}
  role="img"
  aria-label={label}
  style:--color-primary={resolvedPaint}
  class={chartFigure({ series, fluid: width === undefined, class: `${styles.root()} ${className}` })}
  onpointermove={handleHistogramMove}
  onpointerleave={() => (hoveredBin = null)}
>
  <span
    bind:this={probe}
    data-chart-rhythm-probe
    aria-hidden="true"
    class="pointer-events-none invisible absolute start-0 top-0 h-[var(--reddb-spatial-control-height-md)] w-[var(--reddb-spatial-inset-sm)]"
  ></span>
  {#if chart.Engine}
    {@const Engine = chart.Engine}
    <Engine
      {data}
      width={drawingWidth}
      height={drawingHeight}
      {padding}
      bandPadding={BAND_PADDING}
      {countTicks}
      {binTicks}
    />
    {#if statMarkers.length > 0}
      <svg
        data-histogram-markers
        aria-hidden="true"
        width={drawingWidth}
        height={drawingHeight}
        viewBox={`0 0 ${drawingWidth} ${drawingHeight}`}
        class="pointer-events-none absolute inset-0 h-full w-full"
      >
        {#each statMarkers as marker (marker.id)}
          <line
            x1={marker.x}
            x2={marker.x}
            y1={padding.top}
            y2={Math.max(padding.top, drawingHeight - padding.bottom)}
            stroke={marker.color}
            stroke-width="1.25"
            stroke-dasharray="3 2"
            stroke-opacity="0.85"
          />
          <text
            x={marker.anchor === "end" ? Math.max(padding.left + 2, marker.x - 4) : Math.min(drawingWidth - padding.right - 2, marker.x + 4)}
            y={marker.y}
            text-anchor={marker.anchor}
            fill={marker.color}
            stroke="var(--reddb-color-background)"
            stroke-width="3"
            paint-order="stroke"
            class="font-code text-caption font-medium numeric"
          >
            {marker.label}
          </text>
        {/each}
      </svg>
    {/if}
    {#if hoveredBin && data.length > 0}
      {@const plotW = Math.max(1, drawingWidth - padding.left - padding.right)}
      {@const bandW = plotW / data.length}
      <span
        data-histogram-highlight
        aria-hidden="true"
        class={styles.highlight()}
        style:left={`${hoveredBin.left + padding.left + hoveredBin.index * bandW}px`}
        style:top={`${hoveredBin.top + padding.top}px`}
        style:width={`${bandW}px`}
        style:height={`${Math.max(0, drawingHeight - padding.top - padding.bottom)}px`}
      ></span>
    {/if}
  {:else}
    <!-- The drawing's own height before it exists: `height`, or ROWS of the
         Density's control height — the length the probe reads once mounted —
         so the swap to the engine moves nothing (CLS 0) at every stop. -->
    <div
      data-chart-placeholder
      aria-hidden="true"
      class="w-full"
      style:height={height === undefined ? `calc(var(--reddb-spatial-control-height-md) * ${ROWS})` : `${height}px`}
    ><Skeleton shape={"column"} class="h-full max-w-none" /></div>
  {/if}
  <ChartHoverTooltip payload={hoverTooltip} />
</figure>
