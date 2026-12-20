<!--
  Chrome DevTools-precision Interactive FlameGraph.
  Density-aware stack frames with 1px grid, top time ruler, trace minimap,
  clickable breadcrumb trail, async/wait/GC hatch styling, self-time accent bar,
  search match summary, and frosted inclusive/self tooltips.
-->
<script module lang="ts">
  export type { FlameNode } from "./core/dense-charts";
</script>

<script lang="ts">
  import { quietControl } from "@reddb-io/design-system/base";
  import { chartActionTarget } from "./internal/frame-control-classes";
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";
  import {
    chartLabelSurface,
    chartRowSize,
    formatCompactNumber,
    layoutFlameGraph,
    type FlameNode,
    type PositionedFlameFrame,
  } from "./core/dense-charts";
  import type { CompactUnit } from "./viz-core";

  export interface Props {
    /** Root execution or allocation frame containing nested child frames. */
    root: FlameNode;
    /** Accessible chart description. */
    label?: string;
    /** Optional search string highlighting matching frames and dimming non-matches. */
    highlightQuery?: string;
    /** Preferred frame height in pixels (default `16`). The interaction target sets the minimum. */
    rowHeight?: number;
    /** Formatting unit for frame values (defaults to `"duration-ms"`). */
    unit?: CompactUnit;
    /** Optional custom value formatter overriding `unit`. */
    format?: (value: number) => string;
    /** Called when a user zooms into a frame (or resets to root). */
    onzoom?: (frameId: string | null) => void;
    /** Additional classes merged onto the root figure. */
    class?: string;
  }

  const {
    root,
    label = "Execution flame graph",
    highlightQuery = "",
    rowHeight = 16,
    unit = "duration-ms",
    format,
    onzoom,
    class: className = "",
  }: Props = $props();

  const fmt = $derived(format ?? ((v: number) => formatCompactNumber(v, unit)));
  let zoomedId = $state<string | null>(null);
  let containerEl = $state<HTMLElement>();
  let stageWidth = $state(640);
  let hovered = $state<{ frame: PositionedFlameFrame; x: number; y: number; w: number; h: number } | null>(null);

  const layout = $derived(layoutFlameGraph(root, zoomedId));
  const query = $derived(highlightQuery.trim().toLowerCase());
  const rowSize = $derived(chartRowSize(rowHeight));
  const stageHeight = $derived(`calc(${layout.maxDepth + 1} * (${rowSize} + 1px) + 4px)`);

  const matchSummary = $derived.by(() => {
    if (!query) return null;
    let count = 0;
    let selfSum = 0;
    for (const f of layout.frames) {
      if (f.name.toLowerCase().includes(query) || (f.category?.toLowerCase().includes(query) ?? false)) {
        count += 1;
        selfSum += f.selfValue;
      }
    }
    return { count, selfSum, pct: (selfSum / layout.totalValue) * 100 };
  });

  function zoomTo(id: string | null): void {
    zoomedId = id === root.id ? null : id;
    onzoom?.(zoomedId);
  }

  const tooltip = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hovered) return null;
    const f = hovered.frame;
    return {
      x: hovered.x,
      y: hovered.y,
      containerWidth: hovered.w,
      containerHeight: hovered.h,
      title: f.name,
      subtitle: `${f.category ? `${f.category} · ` : ""}${fmt(f.startTime)} to ${fmt(f.endTime)}`,
      items: [
        {
          id: "total",
          label: "Total",
          value: fmt(f.value),
          detail: `${f.percentOfRoot.toFixed(1)}%`,
          color: f.color,
        },
        {
          id: "self",
          label: "Self",
          value: fmt(f.selfValue),
          detail: `${((f.selfValue / layout.totalValue) * 100).toFixed(1)}%`,
        },
      ],
    };
  });

  function onFrameMove(event: PointerEvent, frame: PositionedFlameFrame): void {
    const rect = containerEl?.getBoundingClientRect();
    if (!rect) return;
    hovered = {
      frame,
      x: event.clientX - rect.left,
      y: event.clientY - rect.top,
      w: rect.width,
      h: rect.height,
    };
  }
</script>

<svelte:window
  onkeydown={(e) => {
    if (e.key === "Escape" && zoomedId !== null) zoomTo(null);
  }}
/>

<figure
  bind:this={containerEl}
  data-ds-chart
  data-chart-kind="flame-graph"
  aria-label={label}
  class={`relative m-0 flex w-full min-w-0 flex-col gap-[var(--reddb-spatial-gap-sm)] ${className}`}
  onpointerleave={() => (hovered = null)}
>
  <!-- Compact breadcrumb + minimap overview + search summary -->
  <div class="flex flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)] rounded-sm border border-muted bg-elevation-sunken-surface px-[var(--reddb-spatial-inset-sm)] py-1 text-caption text-ink-muted">
    <nav aria-label="Flame stack path" class="flex min-w-0 flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)] font-code">
      {#each layout.breadcrumbs as crumb, idx (crumb.id)}
        {#if idx > 0}
          <span aria-hidden="true" class="text-ink-muted">›</span>
        {/if}
        <button
          type="button"
          class={quietControl({
            ink: idx === layout.breadcrumbs.length - 1 ? "foreground" : "muted",
            class: `${chartActionTarget} rounded-sm px-1 py-0 text-caption font-code`,
          })}
          onclick={() => zoomTo(crumb.id)}
        >
          {crumb.name}
        </button>
      {/each}
    </nav>
    <div class="flex items-center gap-[var(--reddb-spatial-gap-md)] font-code numeric">
      {#if matchSummary}
        <span data-flame-matches class="text-foreground">
          {matchSummary.count} match{matchSummary.count === 1 ? "" : "es"} · {fmt(matchSummary.selfSum)} ({matchSummary.pct.toFixed(1)}%)
        </span>
      {:else}
        <span>{layout.frames.length} frames · {fmt(layout.totalValue)}</span>
      {/if}
      {#if zoomedId !== null}
        <button
          type="button"
          class={quietControl({ ink: "foreground", class: `${chartActionTarget} rounded-sm px-1.5 py-0 text-caption font-medium` })}
          onclick={() => zoomTo(null)}
        >
          Reset zoom
        </button>
      {/if}
    </div>
  </div>

  <!-- Trace minimap strip (click to reset zoom when zoomed into a subtree) -->
  {#if zoomedId !== null}
    <button
      type="button"
      data-flame-minimap
      aria-label="Reset flame graph zoom to full trace"
      onclick={() => zoomTo(null)}
      class={quietControl({ ink: "muted", class: "relative min-h-[var(--reddb-spatial-target-min)] w-full overflow-hidden rounded-sm border border-muted bg-elevation-sunken-surface p-0" })}
    >
      <span
        aria-hidden="true"
        style:left={`${layout.windowStartFrac * 100}%`}
        style:width={`${layout.windowWidthFrac * 100}%`}
        class="absolute inset-y-0 bg-primary/40 border-x border-primary"
      ></span>
    </button>
  {/if}

  <!-- Top time ruler axis -->
  <div
    data-flame-ruler
    aria-hidden="true"
    class="relative flex h-[var(--reddb-spatial-control-height-3xs)] w-full items-end justify-between border-b border-muted font-code text-caption numeric text-ink-muted"
  >
    {#each layout.ticks as tick (tick.frac)}
      <span>{fmt(tick.time)}</span>
    {/each}
  </div>

  <!-- Density-aware frame stack with subtle 25% gridlines & self-time bottom accent -->
  <div
    bind:clientWidth={stageWidth}
    class="relative w-full overflow-hidden rounded-sm bg-elevation-sunken-surface"
    style:height={stageHeight}
  >
    {#each [0.25, 0.5, 0.75] as gridFrac}
      <div
        aria-hidden="true"
        style:left={`${gridFrac * 100}%`}
        class="pointer-events-none absolute inset-y-0 w-px bg-muted"
      ></div>
    {/each}

    {#each layout.frames as frame (frame.id)}
      {@const pxWidth = frame.width * stageWidth}
      {@const matchesQuery = !query || frame.name.toLowerCase().includes(query) || (frame.category?.toLowerCase().includes(query) ?? false)}
      {@const isHovered = hovered?.frame.id === frame.id}
      {@const dimmed = (query && !matchesQuery) || (hovered !== null && !isHovered && hovered.frame.depth === frame.depth)}
      <button
        type="button"
        aria-label={frame.name}
        data-flame-frame={frame.id}
        data-flame-wait={frame.isWait ? "" : undefined}
        style:left={`${frame.x0 * 100}%`}
        style:width={`max(1px, calc(${frame.width * 100}% - 1px))`}
        style:top={`calc(${frame.depth} * (${rowSize} + 1px) + 2px)`}
        style:height={rowSize}
        style:background={frame.isWait
          ? `repeating-linear-gradient(-45deg, ${chartLabelSurface(frame.color)}, ${chartLabelSurface(frame.color)} 3px, var(--reddb-color-elevation-sunken-surface) 3px, var(--reddb-color-elevation-sunken-surface) 6px)`
          : chartLabelSurface(frame.color)}
        style:opacity={dimmed ? 0.28 : isHovered ? 1 : frame.isWait ? 0.78 : 0.92}
        class={quietControl({
          ink: "foreground",
          class: "absolute flex items-center overflow-hidden rounded-none border-b border-background/50 px-1 text-left font-code text-caption leading-tight text-foreground",
        })}
        onpointerenter={(e) => onFrameMove(e, frame)}
        onpointermove={(e) => onFrameMove(e, frame)}
        onclick={() => zoomTo(frame.id)}
      >
        {#if pxWidth >= 38}
          <span class="truncate font-medium">{frame.name}</span>
        {/if}
        {#if frame.selfRatio > 0.25 && !frame.isWait}
          <span
            aria-hidden="true"
            style:width={`${Math.min(100, frame.selfRatio * 100)}%`}
            class="pointer-events-none absolute bottom-0 left-0 h-0.5 bg-background/60"
          ></span>
        {/if}
      </button>
    {/each}
  </div>
  <ChartHoverTooltip payload={tooltip} />
</figure>
