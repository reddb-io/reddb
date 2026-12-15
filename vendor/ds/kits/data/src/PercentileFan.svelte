<!--
  Concentric Percentile Fan chart (p50 / p90 / p95 / p99) for latency and SLA telemetry (ADR 0065).
  Synchronizes crosshairs via VizSyncGroup and shows all four quantiles simultaneously in a frosted tooltip.
-->
<script module lang="ts">
  export type { PercentilePoint } from "./core/dense-charts";
</script>

<script lang="ts">
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";
  import { buildPercentileFanGeometry, formatCompactNumber, type PercentilePoint } from "./core/dense-charts";
  import { niceTicks, projectValue, type CompactUnit } from "./viz-core";
  import { useVizSync } from "./viz-sync";

  export interface Props {
    /** Ordered quantile samples (`p50`, `p90`, `p95`, `p99`) over time or index. */
    data: readonly PercentilePoint[];
    /** Accessible chart description. */
    label?: string;
    /** Base series color token (defaults to series-1). */
    color?: string;
    /** Chart height in pixels. */
    height?: number;
    /** Formatting unit for quantile values (defaults to `"duration-ms"`). */
    unit?: CompactUnit;
    /** Optional custom value formatter overriding `unit`. */
    format?: (value: number) => string;
    /** Additional classes merged onto the root figure. */
    class?: string;
  }

  const {
    data,
    label = "Latency percentiles",
    color = "var(--reddb-color-series-1)",
    height = 220,
    unit = "duration-ms",
    format,
    class: className = "",
  }: Props = $props();

  const fmt = $derived(format ?? ((v: number) => formatCompactNumber(v, unit)));
  let width = $state(640);
  let hovered = $state<{ idx: number; x: number; y: number } | null>(null);

  const sync = useVizSync();
  let syncX = $state<number | null>(null);
  $effect(() => {
    if (!sync) return;
    return sync.subscribe((snap) => {
      syncX = snap.hoverX;
    });
  });

  const geom = $derived(buildPercentileFanGeometry(data, width, height));
  const yTicks = $derived(niceTicks(geom.yDomain, 4));

  const activeIdx = $derived.by<number | null>(() => {
    if (hovered) return hovered.idx;
    if (syncX === null || data.length === 0) return null;
    let best = 0;
    let bestDist = Infinity;
    for (let i = 0; i < data.length; i++) {
      const dist = Math.abs(data[i]!.x - syncX);
      if (dist < bestDist) {
        bestDist = dist;
        best = i;
      }
    }
    return best;
  });

  const tooltip = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hovered || !data[hovered.idx]) return null;
    const pt = data[hovered.idx]!;
    return {
      x: hovered.x,
      y: hovered.y,
      containerWidth: width,
      containerHeight: height,
      title: pt.label ?? `#${hovered.idx + 1}`,
      items: [
        { id: "p99", label: "p99", value: fmt(pt.p99), color },
        { id: "p95", label: "p95", value: fmt(pt.p95), color },
        { id: "p90", label: "p90", value: fmt(pt.p90), color },
        { id: "p50", label: "p50 (median)", value: fmt(pt.p50), color: "var(--reddb-color-foreground)" },
      ],
    };
  });

  function onPointerMove(event: PointerEvent): void {
    if (data.length === 0) return;
    const rect = (event.currentTarget as HTMLElement).getBoundingClientRect();
    const x = event.clientX - rect.left;
    const y = event.clientY - rect.top;
    let best = 0;
    let bestDist = Infinity;
    for (let i = 0; i < geom.xs.length; i++) {
      const d = Math.abs(geom.xs[i]! - x);
      if (d < bestDist) {
        bestDist = d;
        best = i;
      }
    }
    hovered = { idx: best, x, y };
    sync?.setHoverX(data[best]!.x, label);
  }
</script>

<figure
  data-ds-chart
  data-chart-kind="percentile-fan"
  aria-label={label}
  class={`relative m-0 flex w-full min-w-0 flex-col gap-[var(--reddb-spatial-gap-md)] ${className}`}
>
  <div
    bind:clientWidth={width}
    style:height={`${height}px`}
    role="img"
    aria-label={label}
    class="relative w-full min-w-0 select-none rounded-md"
    onpointermove={onPointerMove}
    onpointerleave={() => {
      hovered = null;
      sync?.setHoverX(null, label);
    }}
  >
    <svg {width} {height} viewBox={`0 0 ${width} ${height}`} class="block h-full w-full">
      {#each yTicks as tick}
        {@const ty = projectValue(tick, geom.yDomain, height - geom.padBottom, geom.padTop)}
        {#if ty >= geom.padTop - 2 && ty <= height - geom.padBottom + 2}
          <line x1={geom.padLeft} x2={width - geom.padRight} y1={ty} y2={ty} stroke="var(--reddb-color-border-muted)" stroke-opacity="0.5" stroke-dasharray="2 3" />
          <text x={geom.padLeft - 6} y={ty + 3} text-anchor="end" fill="var(--reddb-color-ink-muted)" class="font-code text-caption numeric">{fmt(tick)}</text>
        {/if}
      {/each}

      {#if geom.band99Path}
        <path d={geom.band99Path} fill={color} fill-opacity="0.14" />
      {/if}
      {#if geom.band95Path}
        <path d={geom.band95Path} fill={color} fill-opacity="0.26" />
      {/if}
      {#if geom.band90Path}
        <path d={geom.band90Path} fill={color} fill-opacity="0.40" />
      {/if}
      {#if geom.medianPath}
        <path d={geom.medianPath} fill="none" stroke={color} stroke-width="2" stroke-linejoin="round" />
      {/if}

      {#if activeIdx !== null && geom.xs[activeIdx] !== undefined}
        {@const cx = geom.xs[activeIdx]!}
        <line x1={cx} x2={cx} y1={geom.padTop} y2={height - geom.padBottom} stroke="var(--reddb-color-ink-muted)" stroke-width="1" stroke-dasharray="3 2" />
        <circle cx={cx} cy={geom.ys50[activeIdx]!} r="4" fill={color} stroke="var(--reddb-color-background)" stroke-width="1.5" />
        <circle cx={cx} cy={geom.ys99[activeIdx]!} r="3" fill={color} fill-opacity="0.7" stroke="var(--reddb-color-background)" stroke-width="1.2" />
      {/if}
    </svg>
    <ChartHoverTooltip payload={tooltip} />
  </div>
  <div class="flex flex-wrap items-center gap-[var(--reddb-spatial-gap-lg)] text-caption text-ink-muted">
    <span class="inline-flex items-center gap-1.5"><span class="inline-block h-2 w-3 rounded-sm" style:background={color} style:opacity="0.18"></span>p95–p99</span>
    <span class="inline-flex items-center gap-1.5"><span class="inline-block h-2 w-3 rounded-sm" style:background={color} style:opacity="0.34"></span>p90–p95</span>
    <span class="inline-flex items-center gap-1.5"><span class="inline-block h-2 w-3 rounded-sm" style:background={color} style:opacity="0.52"></span>p50–p90</span>
    <span class="inline-flex items-center gap-1.5"><span class="inline-block h-0.5 w-3" style:background={color}></span>p50 median</span>
  </div>
</figure>
