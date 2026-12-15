<script lang="ts">
  import { quietControlPreset } from "@reddb-io/design-system/base";
  import { frameControlClasses as controls } from "./frame-control-classes";
  import type { Snippet } from "svelte";
  import { seriesColor, type VisualizationSeries, type VisualizationRow, type VisualizationSize } from "../visualization";
  import ChartHoverTooltip from "./ChartHoverTooltip.svelte";
  import { setVisualizationHover } from "./visualization-hover";
  import { parseMarkTooltip, type ChartTooltipPayload } from "../core/chart-tooltip";
  interface Props {
    label: string;
    description?: string;
    kind: string;
    width?: number;
    height?: number;
    widthUnits?: number;
    heightUnits?: number;
    size?: VisualizationSize;
    rows?: readonly VisualizationRow[];
    legend?: readonly {id:string;label:string;color?: import("@reddb-io/design-system/base/recipes").ColorToken; series?:VisualizationSeries}[];
    selected?: string;
    onselect?: (id: string) => void;
    detailHref?: string;
    class?: string;
    children: Snippet<[{ width: number; height: number; unit: number }]>;
  }
  let { label, description, kind, width, height, widthUnits, heightUnits, size = "lg", rows = [], legend = [], selected, onselect, detailHref, class: className = "", children }: Props = $props();
  const count = { sm: 6, md: 10, lg: 14 };
  let spatialUnit = $state(0);
  let measuredWidth = $state(0);
  let measuredHeight = $state(0);
  let stageEl = $state<HTMLElement>();
  let hoveredMark = $state<{ id: string; label: string; x: number; y: number } | null>(null);
  const w = $derived(width ?? Math.max(widthUnits === undefined ? 480 : widthUnits * (spatialUnit || 32), measuredWidth || 800));
  const h = $derived(height ?? (measuredHeight || (heightUnits ?? count[size]) * 32));

  function stageCoords(event: PointerEvent): { x: number; y: number } {
    const rect = stageEl?.getBoundingClientRect();
    if (!rect) return { x: 0, y: 0 };
    return { x: event.clientX - rect.left, y: event.clientY - rect.top };
  }

  setVisualizationHover({
    hoveredId: () => hoveredMark?.id ?? null,
    enter(id, markLabel, event) {
      const { x, y } = stageCoords(event);
      hoveredMark = { id, label: markLabel, x, y };
    },
    move(event) {
      if (!hoveredMark) return;
      const { x, y } = stageCoords(event);
      hoveredMark = { ...hoveredMark, x, y };
    },
    leave(id) {
      if (hoveredMark?.id === id) hoveredMark = null;
    },
  });

  const tooltipPayload = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hoveredMark) return null;
    const legendMatch = legend.find((item) => item.id === hoveredMark!.id);
    const rowMatch = rows.find((row) => row.id === hoveredMark!.id);
    const swatch = legendMatch ? seriesColor(legendMatch.series, legendMatch.color) : undefined;
    const parsed = parseMarkTooltip(hoveredMark.label, legendMatch?.label ?? rowMatch?.label, swatch);
    const rect = stageEl?.getBoundingClientRect();
    return {
      x: hoveredMark.x,
      y: hoveredMark.y,
      containerWidth: rect?.width || w,
      containerHeight: rect?.height || h,
      title: parsed.title,
      items: parsed.items,
    };
  });
</script>

<figure data-visualization={kind} class={`relative m-0 flex w-full min-w-0 flex-col gap-[var(--reddb-spatial-gap-md)] text-foreground ${className}`}>
  <figcaption class="flex flex-wrap items-start justify-between gap-[var(--reddb-spatial-gap-sm)]">
    <div class="min-w-0">
      <p class="m-0 text-label">{label}</p>
      {#if description}<p class="m-0 mt-[var(--reddb-spatial-gap-sm)] max-w-prose text-caption text-ink-muted">{description}</p>{/if}
    </div>
    {#if detailHref}<a href={detailHref} class={`${quietControlPreset("foreground")} inline-flex min-h-[var(--reddb-spatial-target-min)] items-center text-caption underline underline-offset-4`}>Explore</a>{/if}
  </figcaption>
  <span aria-hidden="true" bind:clientHeight={spatialUnit} class="pointer-events-none invisible absolute h-[var(--reddb-spatial-control-height-md)] w-[var(--reddb-spatial-inset-sm)]"></span>

<!-- svelte-ignore a11y_no_noninteractive_tabindex (Keyboard access to the scroll region or conditionally interactive mark.) -->
  <div bind:this={stageEl} class="relative min-w-0 overflow-x-auto" tabindex="0" role="region" aria-label={`${label} visualization`} onpointerleave={() => (hoveredMark = null)}>
    <div bind:clientWidth={measuredWidth} bind:clientHeight={measuredHeight}
      class="min-w-[calc(var(--reddb-spatial-control-height-md)*15)]"
      style:min-width={widthUnits === undefined ? undefined : `calc(var(--reddb-spatial-control-height-md) * ${widthUnits})`}
      style:width={width === undefined ? undefined : `${width}px`}
      style:height={height === undefined ? `calc(var(--reddb-spatial-control-height-md) * ${heightUnits ?? count[size]})` : `${height}px`}>
      {@render children({ width: w, height: h, unit: spatialUnit || 32 })}
    </div>
    <ChartHoverTooltip payload={tooltipPayload} />
  </div>
  {#if legend.length}
    <ul aria-label={`${label} legend`} class="m-0 flex list-none flex-wrap gap-[var(--reddb-spatial-gap-md)] p-0 text-caption">
      {#each legend as item (item.id)}
        <li class="flex items-center gap-[var(--reddb-spatial-gap-sm)]">
          <span aria-hidden="true" class="inline-block h-[var(--reddb-spatial-icon-size-sm)] w-[var(--reddb-spatial-icon-size-sm)] rounded-full" style:background={seriesColor(item.series, item.color)}></span>
          {#if onselect}<button type="button" class={`${quietControlPreset()} ${controls.action} cursor-pointer`} aria-pressed={selected===item.id} onclick={()=>onselect?.(item.id)}>{item.label}</button>{:else}{item.label}{/if}
        </li>
      {/each}
    </ul>
  {/if}
  {#if rows.length}
    <!-- A mark's select is also a row's button here: the equivalent control
         that meets the touch floor (WCAG 2.5.8) where a mark drawn smaller
         than 44px does not. -->
    <details class="text-caption" data-mark-equivalent={onselect ? "each" : undefined}>
      <summary class={`${controls.summary} w-fit cursor-pointer text-ink-muted focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus`}>Explore data ({rows.length})</summary>
      <div class="mt-[var(--reddb-spatial-gap-sm)] overflow-auto" style:max-height="calc(var(--reddb-spatial-control-height-md) * 8)">
        <table class="w-full border-collapse text-start text-caption">
          <caption class="sr-only">{label} data</caption>
          <thead><tr class="border-b border-muted text-ink-muted"><th scope="col" class="p-[var(--reddb-spatial-inset-sm)] text-start font-medium">Item</th><th scope="col" class="p-[var(--reddb-spatial-inset-sm)] text-end font-medium">Value</th></tr></thead>
          <tbody>{#each rows as row (row.id)}
            <tr class="border-b border-muted" data-selected={selected === row.id ? "" : undefined}>
              <th scope="row" class="p-[var(--reddb-spatial-inset-sm)] text-start font-regular">
                {#if row.href}<a href={row.href} class={`${quietControlPreset()} ${controls.action} underline`}>{row.label}</a>
                {:else if onselect}<button type="button" data-equivalent-for={row.id} aria-pressed={selected === row.id} onclick={() => onselect?.(row.id)} class={`${quietControlPreset()} ${controls.action} cursor-pointer text-start underline`}>{row.label}</button>
                {:else}{row.label}{/if}
                {#if row.description}<span class="block text-ink-muted">{row.description}</span>{/if}
              </th>
              <td class="p-[var(--reddb-spatial-inset-sm)] text-end font-code numeric">{row.value}</td>
            </tr>
          {/each}</tbody>
        </table>
      </div>
    </details>
  {:else}<p class="m-0 text-caption text-ink-muted">No data available.</p>{/if}
</figure>
