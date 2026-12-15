<!--
  High-density radial arc gauge for real-time NOC/TV wallboards (3-way parity).
  Fills its card cleanly with a wide 200° arc, subtle threshold zone bands,
  optional SLA target tick, aligned header row, and translucent hover tooltip.
-->
<script lang="ts">
  import { formatCompactNumber, type CompactUnit } from "./viz-core";
  import type { ColorToken } from "./core/chart-color";
  import { computeGaugeGeometry } from "./core/dashboard";
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";

  export interface Props {
    /** Current scalar reading plotted on the arc. */
    value: number;
    /** Lower bound of the gauge scale. */
    min?: number;
    /** Upper bound of the gauge scale. */
    max?: number;
    /** Accessible and visible metric name. */
    label: string;
    /** Optional short context below the value (e.g. "Target < 80%"). */
    subtitle?: string;
    /** Value formatting unit (`"percent"`, `"number"`, `"duration-ms"`, `"bytes"`). */
    unit?: CompactUnit;
    /** Threshold at which the arc switches to the warning tone. */
    warningAt?: number;
    /** Threshold at which the arc switches to the danger tone. */
    dangerAt?: number;
    /** Optional target/SLA tick rendered directly on the arc. */
    target?: number;
    /** Explicit Theme or Brand CSS custom property (e.g. `"--reddb-color-brand-primary"` or `"--reddb-color-primary"`). Omitted, uses threshold feedback colors. */
    color?: ColorToken;
    /** Tight wallboard layout using `inset-sm` and compact vertical rhythm. */
    compact?: boolean;
    /** Extra classes merged onto the root figure. */
    class?: string;
  }

  let {
    value,
    min = 0,
    max = 100,
    label,
    subtitle,
    unit = "percent",
    warningAt = 70,
    dangerAt = 88,
    target,
    color,
    compact = false,
    class: className = "",
  }: Props = $props();

  let containerEl = $state<HTMLElement>();
  let hovered = $state<{ x: number; y: number; w: number; h: number } | null>(null);

  const geom = $derived(
    computeGaugeGeometry(value, min, max, warningAt, dangerAt, target, unit, 80, 68, 56, color),
  );

  const statusTag = $derived(
    geom.tone === "danger" ? "CRIT" : geom.tone === "warning" ? "WARN" : "OK",
  );

  const tooltip = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hovered) return null;
    const items = [
      {
        id: "value",
        label: "Current",
        value: geom.formattedValue,
        detail: unit === "percent" ? undefined : `${Math.round(geom.fraction * 100)}%`,
        color: geom.fillColor,
      },
      {
        id: "warn",
        label: "Warn",
        value: formatCompactNumber(warningAt, unit),
      },
      {
        id: "crit",
        label: "Crit",
        value: formatCompactNumber(dangerAt, unit),
      },
    ];
    if (target !== undefined) {
      items.push({
        id: "target",
        label: "Target",
        value: formatCompactNumber(target, unit),
      });
    }
    return {
      x: hovered.x,
      y: hovered.y,
      containerWidth: hovered.w,
      containerHeight: hovered.h,
      title: label,
      subtitle: statusTag,
      items,
    };
  });

  function onMove(event: PointerEvent): void {
    const rect = containerEl?.getBoundingClientRect();
    if (!rect) return;
    hovered = {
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
  data-chart-kind="gauge-chart"
  data-gauge-tone={geom.tone}
  aria-label={`${label}: ${geom.formattedValue}`}
  class={`relative m-0 flex h-full w-full min-w-0 flex-col justify-between rounded-md border border-muted bg-elevation-raised-surface ${
    compact
      ? "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)]"
      : "gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-md)]"
  } ${className}`}
  onpointerenter={onMove}
  onpointermove={onMove}
  onpointerleave={() => (hovered = null)}
>
  <div class="flex w-full min-w-0 items-center justify-between gap-[var(--reddb-spatial-gap-sm)]">
    <span class="min-w-0 truncate text-caption uppercase tracking-wide text-ink-muted">{label}</span>
    <span
      class="shrink-0 font-code text-caption font-medium numeric text-foreground"
    >
      {target !== undefined ? `tgt ${formatCompactNumber(target, unit)}` : statusTag}
    </span>
  </div>

  <div class="flex min-h-0 flex-1 items-center justify-center">
    <svg
      viewBox="0 0 160 94"
      preserveAspectRatio="xMidYMid meet"
      aria-hidden="true"
      class={compact ? "h-full max-h-20 w-full overflow-visible" : "h-full max-h-32 w-full overflow-visible"}
    >
      <!-- Base sunken track -->
      <path
        d={geom.trackPath}
        fill="none"
        stroke="var(--reddb-color-elevation-sunken-surface)"
        stroke-width="11"
        stroke-linecap="round"
      />
      <!-- Subtle warning & danger threshold bands on track -->
      {#if geom.warningTrackPath}
        <path
          d={geom.warningTrackPath}
          fill="none"
          stroke="var(--reddb-color-feedback-warning-fill)"
          stroke-opacity="0.22"
          stroke-width="11"
        />
      {/if}
      {#if geom.dangerTrackPath}
        <path
          d={geom.dangerTrackPath}
          fill="none"
          stroke="var(--reddb-color-feedback-danger-fill)"
          stroke-opacity="0.25"
          stroke-width="11"
          stroke-linecap="round"
        />
      {/if}
      <!-- Active value arc -->
      {#if geom.valuePath}
        <path
          data-gauge-arc
          d={geom.valuePath}
          fill="none"
          stroke={geom.fillColor}
          stroke-width="11"
          stroke-linecap="round"
          class="transition-[stroke-dashoffset] duration-[var(--reddb-motion-slide-duration)]"
        />
      {/if}
      <!-- Optional SLA target marker -->
      {#if geom.targetPoint}
        <circle
          data-gauge-target
          cx={geom.targetPoint.x}
          cy={geom.targetPoint.y}
          r="3.8"
          fill="var(--reddb-color-foreground)"
          stroke="var(--reddb-color-background)"
          stroke-width="1.6"
        />
      {/if}
      <!-- Centered high-contrast value readout -->
      <text
        x="80"
        y="60"
        text-anchor="middle"
        dominant-baseline="middle"
        fill="var(--reddb-color-foreground)"
        class="font-code text-title font-bold numeric"
      >
        {geom.formattedValue}
      </text>
      <!-- Scale bounds positioned cleanly below the arc tips -->
      <text
        x="24"
        y="91"
        text-anchor="middle"
        fill="var(--reddb-color-ink-muted)"
        class="font-code text-caption numeric"
      >
        {min}
      </text>
      <text
        x="136"
        y="91"
        text-anchor="middle"
        fill="var(--reddb-color-ink-muted)"
        class="font-code text-caption numeric"
      >
        {max}
      </text>
    </svg>
  </div>

  {#if subtitle && !compact}
    <span class="truncate text-center text-caption text-ink-muted">{subtitle}</span>
  {/if}
  <ChartHoverTooltip payload={tooltip} />
</figure>
