<!--
  High-density Bullet Chart (ADR 0065).
  Displays actual performance, target threshold marker, and qualitative ranges
  inside a compact horizontal row suitable for dashboards or DataTable cells.
-->
<script module lang="ts">
  export type { BulletItem } from "./core/dense-charts";
</script>

<script lang="ts">
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";
  import {
    bulletItemPercent,
    formatCompactNumber,
    seriesColor,
    type BulletItem,
  } from "./core/dense-charts";

  export interface Props {
    /** Bullet rows displaying actual value, target marker, and optional qualitative bands. */
    items: readonly BulletItem[];
    /** Accessible chart description. */
    label?: string;
    /** Optional custom value formatter overriding each item's `unit`. */
    format?: (value: number, item: BulletItem) => string;
    /** Additional classes merged onto the root figure. */
    class?: string;
  }

  const {
    items,
    label = "Bullet metrics",
    format,
    class: className = "",
  }: Props = $props();

  let containerEl = $state<HTMLElement>();
  let hovered = $state<{ item: BulletItem; color: string; x: number; y: number; w: number; h: number } | null>(null);

  function fmt(value: number, item: BulletItem): string {
    return format ? format(value, item) : formatCompactNumber(value, item.unit ?? "number");
  }

  const tooltip = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hovered) return null;
    const { item, color } = hovered;
    const diff = item.value - item.target;
    const pct = Math.abs(item.target) > 1e-9 ? (diff / Math.abs(item.target)) * 100 : null;
    return {
      x: hovered.x,
      y: hovered.y,
      containerWidth: hovered.w,
      containerHeight: hovered.h,
      title: item.label,
      subtitle: item.subtitle,
      items: [
        {
          id: "actual",
          label: "Actual",
          value: fmt(item.value, item),
          detail: pct !== null ? `${pct >= 0 ? "+" : ""}${pct.toFixed(1)}% vs target` : undefined,
          color,
        },
        {
          id: "target",
          label: "Target",
          value: fmt(item.target, item),
          color: "var(--reddb-color-foreground)",
        },
      ],
    };
  });

  function onRowMove(event: PointerEvent, item: BulletItem, color: string): void {
    const rect = containerEl?.getBoundingClientRect();
    if (!rect) return;
    hovered = {
      item,
      color,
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
  data-chart-kind="bullet-chart"
  aria-label={label}
  class={`relative m-0 flex w-full min-w-0 flex-col gap-2.5 ${className}`}
  onpointerleave={() => (hovered = null)}
>
  {#each items as item, idx (item.id)}
    {@const maxVal = item.max ?? Math.max(item.value, item.target, item.ranges?.[2] ?? 0, 1)}
    {@const [r1, r2, r3] = item.ranges ?? [maxVal * 0.5, maxVal * 0.8, maxVal]}
    {@const valPct = bulletItemPercent(item.value, maxVal)}
    {@const targetPct = bulletItemPercent(item.target, maxVal)}
    {@const paint = item.color ?? seriesColor(idx)}
    {@const dimmed = hovered !== null && hovered.item.id !== item.id}
    <!-- svelte-ignore a11y_no_static_element_interactions -->
    <div
      data-bullet-row={item.id}
      style:opacity={dimmed ? 0.42 : 1}
      class="grid grid-cols-[minmax(100px,150px)_1fr_72px] items-center gap-2.5 min-w-0 transition-opacity duration-[var(--reddb-motion-press-duration)]"
      onpointerenter={(e) => onRowMove(e, item, paint)}
      onpointermove={(e) => onRowMove(e, item, paint)}
    >
      <div class="flex min-w-0 flex-col">
        <span class="truncate text-caption font-medium text-foreground">{item.label}</span>
        {#if item.subtitle}
          <span class="truncate text-caption text-ink-muted">{item.subtitle}</span>
        {/if}
      </div>
      <div class="relative h-[var(--reddb-spatial-control-height-sm)] w-full overflow-hidden rounded-sm bg-elevation-sunken-surface">
        <div class="absolute inset-y-0 left-0 bg-foreground/8" style:width={`${bulletItemPercent(r3, maxVal)}%`}></div>
        <div class="absolute inset-y-0 left-0 bg-foreground/12" style:width={`${bulletItemPercent(r2, maxVal)}%`}></div>
        <div class="absolute inset-y-0 left-0 bg-foreground/18" style:width={`${bulletItemPercent(r1, maxVal)}%`}></div>
        <div
          class="absolute top-1.5 bottom-1.5 left-0 rounded-r-sm transition-[width] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-spring)]"
          style:width={`${valPct}%`}
          style:background={paint}
        ></div>
        <div
          aria-hidden="true"
          class="absolute top-0.5 bottom-0.5 w-0.5 rounded-full bg-foreground"
          style:left={`calc(${targetPct}% - 1px)`}
        ></div>
      </div>
      <span class="text-right font-code text-caption font-medium numeric text-foreground">
        {fmt(item.value, item)}
      </span>
    </div>
  {/each}
  <ChartHoverTooltip payload={tooltip} />
</figure>
