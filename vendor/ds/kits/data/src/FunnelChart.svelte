<!--
  Connected Tapered Conversion Funnel Chart (ADR 0065).
  Draws continuous trapezoid stages whose bottom edge flows seamlessly into the
  next stage, with adaptive inside/outside value labels (never truncated or
  hidden on narrow stages), VizSyncGroup cross-filtering, and frosted tooltips.
-->
<script module lang="ts">
  export type { FunnelStage } from "./core/dense-charts";
</script>

<script lang="ts">
  import { quietControl } from "@reddb-io/design-system/base";
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";
  import {
    chartRowSize,
    buildFunnelModel,
    buildFunnelTrapezoids,
    formatCompactNumber,
    type FunnelStage,
    type FunnelStageModel,
  } from "./core/dense-charts";
  import type { CompactUnit } from "./viz-core";
  import { useVizSync } from "./viz-sync";

  export interface Props {
    /** Ordered conversion or pipeline stages from top of funnel to completion. */
    stages: readonly FunnelStage[];
    /** Accessible chart description. */
    label?: string;
    /** Preferred stage height in pixels (default `36`). The interaction target sets the minimum. */
    stageHeight?: number;
    /** Formatting unit for stage counts (`"number"`, `"bytes"`, `"duration-ms"`, `"percent"`). */
    unit?: CompactUnit;
    /** Optional custom value formatter overriding `unit`. */
    format?: (value: number) => string;
    /** Called when a user clicks a stage to inspect or cross-filter. */
    onselect?: (id: string) => void;
    /** Additional classes merged onto the root figure. */
    class?: string;
  }

  const {
    stages,
    label = "Conversion funnel",
    stageHeight = 36,
    unit = "number",
    format,
    onselect,
    class: className = "",
  }: Props = $props();

  const fmt = $derived(format ?? ((v: number) => formatCompactNumber(v, unit)));
  const model = $derived(buildFunnelModel(stages));
  const sync = useVizSync();
  let syncCategory = $state<string | null>(null);
  $effect(() => {
    if (!sync) return;
    return sync.subscribe((snap) => {
      syncCategory = snap.selectedCategory;
    });
  });

  let containerEl = $state<HTMLElement>();
  let figureWidth = $state(420);
  let funnelWidth = $state(220);
  let hovered = $state<{ stage: FunnelStageModel; x: number; y: number; w: number; h: number } | null>(null);

  const compact = $derived(figureWidth > 0 && figureWidth < 360);
  const trapezoids = $derived(buildFunnelTrapezoids(model, funnelWidth, stageHeight, fmt));
  const rowSize = $derived(chartRowSize(stageHeight));
  const totalHeight = $derived(Math.max(stageHeight, model.length * stageHeight));
  const activeId = $derived(hovered?.stage.id ?? syncCategory);

  const tooltip = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hovered) return null;
    const s = hovered.stage;
    return {
      x: hovered.x,
      y: hovered.y,
      containerWidth: hovered.w,
      containerHeight: hovered.h,
      title: s.label,
      items: [
        {
          id: "vol",
          label: "Volume",
          value: fmt(s.value),
          detail: `${(s.ratioOfTop * 100).toFixed(1)}% of total`,
          color: s.color,
        },
        {
          id: "conv",
          label: "Step conversion",
          value: `${s.stepConversion.toFixed(1)}%`,
          detail: s.dropOffPercent > 0 ? `−${s.dropOffPercent.toFixed(1)}% drop` : undefined,
        },
      ],
    };
  });

  function onStagePointer(event: PointerEvent, stage: FunnelStageModel): void {
    const rect = containerEl?.getBoundingClientRect();
    if (!rect) return;
    hovered = {
      stage,
      x: event.clientX - rect.left,
      y: event.clientY - rect.top,
      w: rect.width,
      h: rect.height,
    };
  }

  function selectStage(id: string): void {
    sync?.toggleCategory(id);
    onselect?.(id);
  }
</script>

<figure
  bind:this={containerEl}
  bind:clientWidth={figureWidth}
  data-ds-chart
  data-chart-kind="funnel-chart"
  data-funnel-compact={compact ? "" : undefined}
  aria-label={label}
  class={`relative m-0 grid w-full min-w-0 items-start gap-[var(--reddb-spatial-gap-md)] ${
    compact
      ? "grid-cols-[minmax(82px,112px)_1fr]"
      : "grid-cols-[minmax(88px,120px)_1fr_76px]"
  } ${className}`}
  onpointerleave={() => (hovered = null)}
>
  <div class="flex min-w-0 flex-col">
    {#each model as stage (stage.id)}
      {@const dimmed = activeId !== null && activeId !== stage.id}
      <button
        type="button"
        data-funnel-stage={stage.id}
        aria-pressed={syncCategory === stage.id}
        style:height={rowSize}
        style:opacity={dimmed ? 0.42 : 1}
        class={quietControl({ ink: "foreground", class: "flex w-full flex-col justify-center rounded-sm px-[var(--reddb-spatial-gap-sm)] text-left" })}
        onpointerenter={(e) => onStagePointer(e, stage)}
        onpointermove={(e) => onStagePointer(e, stage)}
        onclick={() => selectStage(stage.id)}
      >
        <span class="truncate text-caption font-medium text-foreground">{stage.label}</span>
        {#if compact}
          <span class="font-code text-caption numeric text-ink-muted">{(stage.ratioOfTop * 100).toFixed(1)}%</span>
        {/if}
      </button>
    {/each}
  </div>

  <div
    bind:clientWidth={funnelWidth}
    style:height={`calc(${Math.max(1, model.length)} * ${rowSize})`}
    class="relative min-w-0 w-full overflow-hidden rounded-sm bg-elevation-sunken-surface"
  >
    <svg
      width={funnelWidth}
      preserveAspectRatio="none"
      height={totalHeight}
      viewBox={`0 0 ${funnelWidth} ${totalHeight}`}
      role="group"
      aria-label={`${label} silhouette`}
      class="block h-full w-full"
    >
      {#each trapezoids as trap (trap.stage.id)}
        {@const isFocused = activeId === trap.stage.id}
        {@const dimmed = activeId !== null && !isFocused}
        <!-- svelte-ignore a11y_no_static_element_interactions -->
        <!-- svelte-ignore a11y_click_events_have_key_events -->
        <g
          data-funnel-trapezoid={trap.stage.id}
          data-label-placement={trap.labelPlacement}
          style:opacity={dimmed ? 0.36 : 1}
          class="cursor-pointer transition-opacity duration-[var(--reddb-motion-press-duration)]"
          onpointerenter={(e) => onStagePointer(e, trap.stage)}
          onpointermove={(e) => onStagePointer(e, trap.stage)}
          onclick={() => selectStage(trap.stage.id)}
        >
          <path
            d={trap.path}
            fill={trap.stage.color}
            stroke={isFocused ? "var(--reddb-color-foreground)" : "var(--reddb-color-background)"}
            stroke-width={isFocused ? 1.75 : 1.5}
            stroke-linejoin="round"
          />
          {#if trap.labelPlacement === "outside"}
            <line
              x1={trap.leaderStartX}
              x2={trap.leaderEndX}
              y1={trap.midY}
              y2={trap.midY}
              stroke={trap.stage.color}
              stroke-width="1.25"
              stroke-opacity="0.8"
              class="pointer-events-none"
            />
          {/if}
          <text
            data-funnel-value={trap.stage.id}
            x={trap.labelX}
            y={trap.midY}
            text-anchor={trap.labelPlacement === "inside" ? "middle" : "start"}
            dominant-baseline="middle"
            fill={trap.labelPlacement === "inside" ? "var(--reddb-color-background)" : "var(--reddb-color-foreground)"}
            class="pointer-events-none font-code text-caption font-medium numeric"
          >
            {trap.valueText}
          </text>
        </g>
      {/each}
    </svg>
  </div>

  {#if !compact}
    <div class="flex min-w-0 flex-col">
      {#each model as stage (stage.id)}
        {@const dimmed = activeId !== null && activeId !== stage.id}
        <div
          style:height={rowSize}
          style:opacity={dimmed ? 0.42 : 1}
          class="flex flex-col justify-center text-right font-code text-caption numeric transition-opacity duration-[var(--reddb-motion-press-duration)]"
        >
          <span class="font-medium text-foreground">{(stage.ratioOfTop * 100).toFixed(1)}%</span>
          <span class="text-ink-muted">step {stage.stepConversion.toFixed(0)}%</span>
        </div>
      {/each}
    </div>
  {/if}

  <ChartHoverTooltip payload={tooltip} />
</figure>
