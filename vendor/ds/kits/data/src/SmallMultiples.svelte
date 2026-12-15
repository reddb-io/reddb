<!--
  Synchronized Small Multiples (Trellis) grid (ADR 0065).
  Displays many comparable metrics on a shared Y scale with synchronized hover
  crosshairs across every tile and translucent hover tooltips.
-->
<script module lang="ts">
  export type { SmallMultipleSeries } from "./core/dense-charts";
</script>

<script lang="ts">
  import { quietControl } from "@reddb-io/design-system/base";
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";
  import { buildSmallMultiplesModel, formatCompactNumber, type SmallMultipleSeries } from "./core/dense-charts";
  import type { CompactUnit } from "./viz-core";
  import { useVizSync } from "./viz-sync";

  export interface Props {
    /** Series tiles rendered inside the synchronized trellis grid. */
    series: readonly SmallMultipleSeries[];
    /** Accessible region label describing the trellis group. */
    label?: string;
    /** Whether all tiles share the same Y domain for direct visual comparison. */
    sharedScale?: boolean;
    /** Minimum tile column width in CSS pixels; grid auto-fits smoothly to container density. */
    minTileWidth?: number;
    /** Formatting unit for values (`"number"`, `"bytes"`, `"duration-ms"`, `"percent"`). */
    unit?: CompactUnit;
    /** Optional custom value formatter overriding `unit`. */
    format?: (value: number) => string;
    /** Called when a user clicks a tile to focus or cross-filter it. */
    onselect?: (id: string) => void;
    /** Additional classes merged onto the root container. */
    class?: string;
  }

  const {
    series,
    label = "Small multiples",
    sharedScale = true,
    minTileWidth = 172,
    unit = "number",
    format,
    onselect,
    class: className = "",
  }: Props = $props();

  const fmt = $derived(format ?? ((v: number) => formatCompactNumber(v, unit)));
  const TILE_W = 180;
  const TILE_H = 56;
  const model = $derived(buildSmallMultiplesModel(series, TILE_W, TILE_H, sharedScale));

  const sync = useVizSync();
  let syncIndex = $state<number | null>(null);
  let syncCategory = $state<string | null>(null);
  $effect(() => {
    if (!sync) return;
    return sync.subscribe((snap) => {
      syncIndex = snap.hoverX !== null ? Math.round(snap.hoverX) : null;
      syncCategory = snap.selectedCategory;
    });
  });

  let hoveredTile = $state<{ id: string; pointIdx: number; x: number; y: number; w: number; h: number } | null>(null);
  const activeIdx = $derived(hoveredTile?.pointIdx ?? syncIndex);

  const tooltip = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hoveredTile) return null;
    const tile = model.tiles.find((t) => t.id === hoveredTile!.id);
    const pt = tile?.points[hoveredTile.pointIdx];
    if (!tile || !pt) return null;
    return {
      x: hoveredTile.x,
      y: hoveredTile.y,
      containerWidth: hoveredTile.w,
      containerHeight: hoveredTile.h,
      title: `${tile.label} · ${pt.label}`,
      items: [{ id: tile.id, label: tile.subtitle ?? "Value", value: fmt(pt.value), color: tile.color }],
    };
  });

  function onTileMove(event: PointerEvent, tileId: string, count: number): void {
    if (count === 0) return;
    const rect = (event.currentTarget as HTMLElement).getBoundingClientRect();
    const x = event.clientX - rect.left;
    const y = event.clientY - rect.top;
    const frac = Math.max(0, Math.min(1, x / Math.max(1, rect.width)));
    const idx = Math.round(frac * (count - 1));
    hoveredTile = { id: tileId, pointIdx: idx, x, y, w: rect.width, h: rect.height };
    sync?.setHoverX(idx, label);
  }
</script>

<div
  data-ds-chart
  data-chart-kind="small-multiples"
  role="region"
  aria-label={label}
  style:grid-template-columns={`repeat(auto-fill, minmax(${minTileWidth}px, 1fr))`}
  class={`grid gap-[var(--reddb-spatial-gap-sm)] w-full min-w-0 ${className}`}
>
  {#each model.tiles as tile (tile.id)}
    {@const isDimmed = syncCategory !== null && syncCategory !== tile.id}
    {@const activePt = activeIdx !== null ? tile.points[Math.max(0, Math.min(tile.points.length - 1, activeIdx))] : null}
    <div
      data-small-multiple-tile={tile.id}
      role="button"
      tabindex="0"
      aria-pressed={syncCategory === tile.id}
      style:opacity={isDimmed ? 0.42 : 1}
      class={quietControl({ ink: "foreground", class: "relative flex flex-col gap-1.5 rounded-md border border-muted bg-elevation-sunken-surface p-[var(--reddb-spatial-inset-sm)] text-left" })}
      onpointermove={(e) => onTileMove(e, tile.id, tile.points.length)}
      onpointerleave={() => {
        if (hoveredTile?.id === tile.id) hoveredTile = null;
        sync?.setHoverX(null, label);
      }}
      onclick={() => {
        sync?.toggleCategory(tile.id);
        onselect?.(tile.id);
      }}
      onkeydown={(e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          sync?.toggleCategory(tile.id);
          onselect?.(tile.id);
        }
      }}
    >
      <div class="flex items-baseline justify-between gap-[var(--reddb-spatial-gap-md)] min-w-0">
        <span class="truncate text-caption font-medium text-foreground">{tile.label}</span>
        <span class="shrink-0 font-code text-caption font-medium numeric text-foreground">
          {fmt(activePt ? activePt.value : tile.latest)}
        </span>
      </div>
      {#if tile.subtitle || tile.deltaPercent !== null}
        <div class="flex items-center justify-between gap-[var(--reddb-spatial-gap-md)] text-caption text-ink-muted">
          <span class="truncate">{tile.subtitle ?? ""}</span>
          {#if tile.deltaPercent !== null}
            <span class="shrink-0 font-code numeric" style:color={tile.deltaPercent >= 0 ? "var(--reddb-color-feedback-success-foreground)" : "var(--reddb-color-feedback-danger-foreground)"}>
              {tile.deltaPercent >= 0 ? "+" : ""}{tile.deltaPercent.toFixed(1)}%
            </span>
          {/if}
        </div>
      {/if}
      <svg viewBox={`0 0 ${TILE_W} ${TILE_H}`} class="h-14 w-full overflow-visible" aria-hidden="true">
        {#if tile.areaPath}
          <path d={tile.areaPath} fill={tile.color} fill-opacity="0.14" />
        {/if}
        {#if tile.linePath}
          <path d={tile.linePath} fill="none" stroke={tile.color} stroke-width="1.75" stroke-linejoin="round" stroke-linecap="round" />
        {/if}
        {#if activePt}
          <line x1={activePt.x} x2={activePt.x} y1="2" y2={TILE_H - 2} stroke="var(--reddb-color-ink-muted)" stroke-width="1" stroke-dasharray="2 2" />
          <circle cx={activePt.x} cy={activePt.y} r="3.5" fill={tile.color} stroke="var(--reddb-color-background)" stroke-width="1.5" />
        {/if}
      </svg>
      {#if hoveredTile?.id === tile.id}
        <ChartHoverTooltip payload={tooltip} />
      {/if}
    </div>
  {/each}
</div>
