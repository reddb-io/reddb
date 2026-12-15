<script lang="ts">
  import type { Snippet } from "svelte";
  import { circularFocus, circularModel, type PieSlice, type DonutReading } from "../core/circular-chart";
  import type { ChartPalette } from "../core/chart-color";
  import type { ChartTooltipPayload } from "../core/chart-tooltip";
  import Canvas from "./ChartCanvas.svelte";
  import ChartHoverTooltip from "./ChartHoverTooltip.svelte";
  import Mark from "./VisualizationMark.svelte";
  import { RadialContent } from "@reddb-io/design-system/base";

  let { data, label, thickness, selected, palette, labels, format, height, center, onselect }: {
    data: readonly PieSlice[]; label: string; thickness?: number; selected?: string | null; palette?: ChartPalette;
    labels: "none" | "value" | "percent"; format: (value: number) => string; height: string;
    center?: Snippet<[DonutReading]>; onselect?: (id: string) => void;
  } = $props();

  let width = $state(640), measuredHeight = $state(320);
  let plotEl = $state<HTMLElement>();
  let hovered = $state<{ id: string; x: number; y: number } | null>(null);

  const model = $derived(circularModel(data, thickness, selected, palette));
  const diameter = $derived(Math.max(1, Math.min(width, measuredHeight) - 16));
  const centerSize = $derived(diameter * (1 - (thickness ?? 1)) * 0.9);

  const activeSliceId = $derived(hovered?.id ?? selected ?? null);
  const hoveredSlice = $derived(hovered ? model.slices.find((s) => s.id === hovered!.id) ?? null : null);

  const activeReading = $derived<DonutReading>(
    hoveredSlice
      ? {
          total: model.reading.total,
          value: hoveredSlice.value,
          percent: hoveredSlice.fraction * 100,
          selected: hoveredSlice,
        }
      : model.reading,
  );

  const tooltipPayload = $derived<ChartTooltipPayload | null>(
    hovered && hoveredSlice
      ? {
          x: hovered.x,
          y: hovered.y,
          containerWidth: width,
          containerHeight: measuredHeight,
          title: hoveredSlice.label,
          items: [
            {
              id: hoveredSlice.id,
              label: label,
              value: format(hoveredSlice.value),
              detail: `${(hoveredSlice.fraction * 100).toFixed(1)}%`,
              color: hoveredSlice.paint,
            },
          ],
        }
      : null,
  );

  function pointerCoords(event: PointerEvent): { x: number; y: number } {
    const rect = plotEl?.getBoundingClientRect();
    if (!rect) return { x: width / 2, y: measuredHeight / 2 };
    return { x: event.clientX - rect.left, y: event.clientY - rect.top };
  }
</script>
<!-- svelte-ignore a11y_no_noninteractive_element_interactions (Delegated arrow-key navigation between focusable SVG marks.) -->
<div bind:this={plotEl} role="group" aria-label={`${label} slices`} onkeydown={circularFocus} onpointerleave={() => (hovered = null)} data-circular-plot class={`relative grid min-h-0 min-w-0 place-items-center ${height === "100%" ? "flex-1" : "shrink-0"}`} style:height bind:clientWidth={width} bind:clientHeight={measuredHeight}>
  <Canvas {width} height={measuredHeight} {label}>
    {#each model.slices.filter(slice => slice.path) as slice (slice.id)}
      {@const isFocused = activeSliceId === slice.id}
      {@const isDimmed = activeSliceId !== null && !isFocused}
      {@const sliceScale = hovered?.id === slice.id ? (diameter * 1.035) / 200 : diameter / 200}
      <Mark id={slice.id} label={`${slice.label}: ${format(slice.value)} (${(slice.fraction * 100).toFixed(1)}%)`} selected={selected ?? ""} {onselect}>
        <!-- svelte-ignore a11y_no_static_element_interactions (Parent Mark supplies button/group role and keyboard activation.) -->
        <path
          data-slice={slice.id}
          d={slice.path}
          transform={`translate(${width / 2} ${measuredHeight / 2}) scale(${sliceScale})`}
          fill={slice.paint}
          stroke={isFocused ? "var(--reddb-color-foreground)" : "var(--reddb-color-background)"}
          stroke-width={isFocused ? 2 : 1}
          style:opacity={isDimmed ? 0.36 : 1}
          class="transition-[transform,opacity] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)]"
          onpointerenter={(event) => {
            const { x, y } = pointerCoords(event);
            hovered = { id: slice.id, x, y };
          }}
          onpointermove={(event) => {
            const { x, y } = pointerCoords(event);
            hovered = { id: slice.id, x, y };
          }}
          onpointerleave={() => {
            if (hovered?.id === slice.id) hovered = null;
          }}
        />
      </Mark>
      {#if labels !== "none" && slice.fraction >= 0.08 && diameter >= 160}
        <text x={width / 2 + slice.centroid[0] * diameter / 200} y={measuredHeight / 2 + slice.centroid[1] * diameter / 200} text-anchor="middle" dominant-baseline="middle" fill="var(--reddb-color-foreground)" stroke="var(--reddb-color-background)" stroke-width="3" paint-order="stroke" class="pointer-events-none text-caption">{labels === "percent" ? `${(slice.fraction * 100).toFixed(0)}%` : format(slice.value)}</text>
      {/if}
    {/each}
  </Canvas>
  {#if thickness !== undefined}
    <div data-donut-center class="pointer-events-none absolute grid place-items-center overflow-hidden" style:width={`${centerSize}px`} style:height={`${centerSize}px`}>
      {#if center}{@render center(activeReading)}{:else}<RadialContent title={activeReading.total ? activeReading.selected?.label ?? "Total" : "No contributions"} value={format(activeReading.value)} />{/if}
    </div>
  {/if}
  {#if !model.reading.total && thickness === undefined}<span data-circular-empty class="absolute text-caption text-ink-muted">No contributions</span>{/if}
  <ChartHoverTooltip payload={tooltipPayload} />
</div>
