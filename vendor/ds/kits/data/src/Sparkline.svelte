<!-- Compact trend marks; LayerChart-powered per ADR 0013. -->
<script module lang="ts">
  export type { SparklineVariant } from "./chart";
  export type { ChartCurve, ChartSeries } from "./chart";
  export type { ChartLoading } from "./chart-loading";
</script>

<script lang="ts">
  import { Skeleton } from "@reddb-io/design-system/base";
  import { tokenColor } from "@reddb-io/design-system/base/recipes";

  import type { SparklineContract } from "./core/contracts/sparkline";
  import { onMount } from "svelte";
  import { COMFORTABLE_CHART_RHYTHM, formatChartNumber, observeChartRhythm, type ChartCurve, type ChartSeries, type SparklineVariant } from "./chart";
  import { chartFigure } from "./chart.variants";
  import { sparklineEngine } from "./chart-engines";
  import { lazyChart } from "./chart-loader.svelte";
  import type { ChartLoading } from "./chart-loading";
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";
  import { useVizSync } from "./viz-sync";

  interface Props extends SparklineContract {
    /** Extra classes, merged onto the chart's root `figure`. */
    class?: string;
  }

  let {
    values,
    label = "Trend",
    strokeWidth = 2, series = 1, color,
    variant = "line",
    curve = "smooth",
    width,
    height,
    loading = "lazy",
    showEndpoints = false,
    referenceValue,
    class: className = "",
  }: Props = $props();

  const sync = useVizSync();
  let syncIdx = $state<number | null>(null);
  $effect(() => {
    if (!sync) return;
    return sync.subscribe((snap) => {
      syncIdx = snap.hoverX !== null ? Math.round(snap.hoverX) : null;
    });
  });

  const ROWS = 1.5;
  let box = $state<DOMRectReadOnly>();
  let rhythm = $state(COMFORTABLE_CHART_RHYTHM);
  let probe: HTMLElement;
  let figure = $state<HTMLElement>();
  const chart = lazyChart(sparklineEngine, () => figure, () => loading);
  onMount(() => observeChartRhythm(probe, (next) => (rhythm = next)));

  const safeValues = $derived(values ?? []);
  const data = $derived(safeValues.map((y, x) => ({ x, y })));
  const drawingWidth = $derived(width ?? (box && box.width > 0 ? Math.floor(box.width) : 160));
  const drawingHeight = $derived(height ?? Math.round(rhythm.row * ROWS));
  const resolvedPaint = $derived(tokenColor(color, `var(--reddb-composition-accent, var(--reddb-color-series-${series}))`));

  let hoveredIndex = $state<number | null>(null);

  const bounds = $derived.by(() => {
    let min = Infinity;
    let max = -Infinity;
    for (const v of safeValues) {
      if (Number.isFinite(v)) {
        if (v < min) min = v;
        if (v > max) max = v;
      }
    }
    if (!Number.isFinite(min)) return { min: 0, max: 1 };
    if (min === max) return { min: min - 1, max: max + 1 };
    return { min: variant === "line" ? min : Math.min(0, min), max };
  });

  const activeIndex = $derived(hoveredIndex ?? syncIdx);

  const hoveredPoint = $derived.by(() => {
    if (activeIndex === null || values.length === 0) return null;
    const idx = Math.max(0, Math.min(values.length - 1, activeIndex));
    const val = values[idx]!;
    const fracX = values.length === 1 ? 0.5 : idx / (values.length - 1);
    const pad = 2;
    const x = pad + fracX * Math.max(1, drawingWidth - pad * 2);
    const fracY = (val - bounds.min) / Math.max(1e-9, bounds.max - bounds.min);
    const y = Math.max(pad, Math.min(drawingHeight - pad, drawingHeight - pad - fracY * Math.max(1, drawingHeight - pad * 2)));
    const first = values[0]!;
    const deltaPct = first !== 0 && idx > 0 ? ((val - first) / Math.abs(first)) * 100 : null;
    return { idx, val, x, y, deltaPct, local: hoveredIndex !== null };
  });

  const referenceY = $derived.by<number | null>(() => {
    if (referenceValue === undefined || !Number.isFinite(referenceValue)) return null;
    const pad = 2;
    const fracY = (referenceValue - bounds.min) / Math.max(1e-9, bounds.max - bounds.min);
    return Math.max(pad, Math.min(drawingHeight - pad, drawingHeight - pad - fracY * Math.max(1, drawingHeight - pad * 2)));
  });

  const latestPoint = $derived.by(() => {
    if (!showEndpoints || values.length === 0) return null;
    const idx = values.length - 1;
    const val = values[idx]!;
    const pad = 2;
    const fracY = (val - bounds.min) / Math.max(1e-9, bounds.max - bounds.min);
    return {
      x: drawingWidth - pad,
      y: Math.max(pad, Math.min(drawingHeight - pad, drawingHeight - pad - fracY * Math.max(1, drawingHeight - pad * 2))),
    };
  });

  const hoverTooltip = $derived<ChartTooltipPayload | null>(
    hoveredPoint && hoveredPoint.local
      ? {
          x: hoveredPoint.x,
          y: hoveredPoint.y,
          containerWidth: drawingWidth,
          containerHeight: drawingHeight,
          items: [
            {
              id: String(hoveredPoint.idx),
              label: `${label} #${hoveredPoint.idx + 1}`,
              value: formatChartNumber(hoveredPoint.val),
              detail:
                hoveredPoint.deltaPct !== null
                  ? `${hoveredPoint.deltaPct >= 0 ? "+" : ""}${hoveredPoint.deltaPct.toFixed(1)}%`
                  : undefined,
              color: resolvedPaint,
            },
          ],
        }
      : null,
  );

  function handlePointerMove(event: PointerEvent): void {
    if (values.length === 0) return;
    const rect = (event.currentTarget as HTMLElement).getBoundingClientRect();
    const frac = Math.max(0, Math.min(1, (event.clientX - rect.left) / Math.max(1, rect.width)));
    const idx = values.length === 1 ? 0 : Math.round(frac * (values.length - 1));
    hoveredIndex = idx;
    sync?.setHoverX(idx, label);
  }
</script>

<figure
  bind:this={figure}
  data-ds-chart
  aria-busy={!chart.Engine || undefined}
  data-chart-loaded={chart.Engine ? "" : undefined}
  data-chart-kind="sparkline"
  data-chart-variant={variant}
  data-chart-series={series}
  data-chart-width={width === undefined ? "fluid" : "fixed"}
  bind:contentRect={box}
  role="img"
  aria-label={label}
  style:--color-primary={resolvedPaint}
  class={chartFigure({ series, fluid: width === undefined, class: `overflow-visible ${width === undefined ? "block w-full" : "inline-block max-w-full"} ${className}` })}
  onpointermove={handlePointerMove}
  onpointerleave={() => { hoveredIndex = null; sync?.setHoverX(null, label); }}
>
  <span
    bind:this={probe}
    data-chart-rhythm-probe
    aria-hidden="true"
    class="pointer-events-none invisible absolute start-0 top-0 h-[var(--reddb-spatial-control-height-md)] w-[var(--reddb-spatial-inset-sm)]"
  ></span>
  {#if chart.Engine}
    {@const Engine = chart.Engine}
    <div class="relative" style:width={`${drawingWidth}px`} style:height={`${drawingHeight}px`}>
      <Engine {strokeWidth} {data} {curve} {variant} width={drawingWidth} height={drawingHeight} />
      {#if referenceY !== null}
        <span
          data-sparkline-reference
          aria-hidden="true"
          class="pointer-events-none absolute inset-x-0 border-t border-dashed border-ink-muted/60"
          style:top={`${referenceY}px`}
        ></span>
      {/if}
      {#if latestPoint && !hoveredPoint}
        <span
          data-sparkline-endpoint
          aria-hidden="true"
          class="pointer-events-none absolute size-2 -translate-x-1/2 -translate-y-1/2 rounded-full border border-background"
          style:left={`${latestPoint.x}px`}
          style:top={`${latestPoint.y}px`}
          style:background={resolvedPaint}
        ></span>
      {/if}
      {#if hoveredPoint}
        <span
          data-sparkline-crosshair
          aria-hidden="true"
          class="pointer-events-none absolute top-0 bottom-0 w-px bg-foreground/30"
          style:left={`${hoveredPoint.x}px`}
        ></span>
        <span
          data-sparkline-dot
          aria-hidden="true"
          class="pointer-events-none absolute size-2.5 -translate-x-1/2 -translate-y-1/2 rounded-full border-2 border-background shadow-sm"
          style:left={`${hoveredPoint.x}px`}
          style:top={`${hoveredPoint.y}px`}
          style:background={resolvedPaint}
        ></span>
      {/if}
    </div>
  {:else}
    <!-- The drawing's own height before it exists: `height`, or ROWS of the
         Density's control height — the length the probe reads once mounted —
         so the swap to the engine moves nothing (CLS 0) at every stop. -->
    <div
      data-chart-placeholder
      aria-hidden="true"
      class="max-w-full"
      style:height={height === undefined ? `calc(var(--reddb-spatial-control-height-md) * ${ROWS})` : `${height}px`}
      style:width={width === undefined ? "100%" : `${width}px`}
    ><Skeleton shape={variant === "bar" ? "column" : variant} class="h-full max-w-none" /></div>
  {/if}
  <ChartHoverTooltip payload={hoverTooltip} />
</figure>
