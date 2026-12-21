<!--
  Discrete State Timeline across rows/nodes (leader, follower, degraded, offline).
  Supports VizSyncGroup crosshair sync, focus dimming, and frosted duration tooltips.
-->
<script module lang="ts">
  export type { StateTimelineRow, StateTimelineSegment } from "./core/dense-charts";
  export type { StateTimelineSize } from "./state-timeline.variants";
</script>

<script lang="ts">
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import { stateTimeline, stateTimelineTrackHeight, type StateTimelineSize } from "./state-timeline.variants";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";
  import {
    chartLabelSurface,
    formatCompactNumber,
    stateSegmentColor,
    stateTimelineDomain,
    type StateTimelineRow,
    type StateTimelineSegment,
  } from "./core/dense-charts";
  import { projectValue } from "./viz-core";
  import { useVizSync } from "./viz-sync";

  export interface Props {
    /** Named rows (nodes, shards, services) each containing timestamped state segments. */
    rows: readonly StateTimelineRow[];
    /** Accessible chart description. */
    label?: string;
    /** Row bar height in pixels, when no `size` is set. */
    rowHeight?: number;
    /** The track's height in control steps, relative to Density: `"xs"` to `"lg"`. Omitted, the track is `rowHeight` pixels tall. */
    size?: StateTimelineSize;
    /** Optional formatter for timestamps/offsets shown in hover tooltips. */
    formatTime?: (t: number) => string;
    /** Additional classes merged onto the root figure. */
    class?: string;
  }

  const {
    rows,
    label = "State timeline",
    rowHeight = 24,
    size,
    formatTime = (t: number) => formatCompactNumber(t, "duration-ms"),
    class: className = "",
  }: Props = $props();

  const domain = $derived(stateTimelineDomain(rows));
  const styles = $derived(stateTimeline({ size }));
  let containerEl = $state<HTMLElement>();
  let hovered = $state<{
    rowLabel: string;
    seg: StateTimelineSegment;
    x: number;
    y: number;
    w: number;
    h: number;
  } | null>(null);

  const sync = useVizSync();
  let syncHoverX = $state<number | null>(null);
  $effect(() => {
    if (!sync) return;
    return sync.subscribe((snap) => {
      syncHoverX = snap.hoverX;
    });
  });

  const syncCursorPercent = $derived(
    syncHoverX !== null && syncHoverX >= domain.min && syncHoverX <= domain.max
      ? projectValue(syncHoverX, domain, 0, 100)
      : null,
  );

  const tooltip = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hovered) return null;
    const dur = Math.max(0, hovered.seg.end - hovered.seg.start);
    return {
      x: hovered.x,
      y: hovered.y,
      containerWidth: hovered.w,
      containerHeight: hovered.h,
      title: hovered.rowLabel,
      items: [
        {
          id: "state",
          label: hovered.seg.state,
          value: formatTime(dur),
          detail: hovered.seg.detail,
          color: stateSegmentColor(hovered.seg),
        },
      ],
    };
  });

  function onSegmentMove(event: PointerEvent, rowLabel: string, seg: StateTimelineSegment): void {
    const rect = containerEl?.getBoundingClientRect();
    if (!rect) return;
    const x = event.clientX - rect.left;
    const y = event.clientY - rect.top;
    hovered = { rowLabel, seg, x, y, w: rect.width, h: rect.height };
  }
</script>

<figure
  bind:this={containerEl}
  data-ds-chart
  data-chart-kind="state-timeline"
  aria-label={label}
  class={styles.root({ class: className })}
  onpointerleave={() => {
    hovered = null;
    sync?.setHoverX(null, label);
  }}
>
  {#each rows as row (row.id)}
    <div class={styles.row()}>
      <span class={styles.label()}>{row.label}</span>
      <div class={styles.track()} style:height={stateTimelineTrackHeight(size, rowHeight)}>
        {#each row.segments as seg, idx (`${row.id}-${idx}`)}
          {@const leftPct = projectValue(seg.start, domain, 0, 100)}
          {@const rightPct = projectValue(seg.end, domain, 0, 100)}
          {@const widthPct = Math.max(0.5, rightPct - leftPct)}
          {@const active = hovered?.seg === seg}
          {@const dimmed = hovered !== null && hovered.seg.state !== seg.state}
          <!-- svelte-ignore a11y_no_static_element_interactions -->
          <div
            data-timeline-segment={seg.state}
            style:left={`${leftPct}%`}
            style:width={`${widthPct}%`}
            style:background={chartLabelSurface(stateSegmentColor(seg))}
            style:opacity={dimmed ? 0.35 : active ? 1 : 0.88}
            class={styles.segment()}
            onpointermove={(e) => onSegmentMove(e, row.label, seg)}
          >
            {#if widthPct >= 14}
              <span class={styles.name()}>{seg.state}</span>
            {/if}
          </div>
        {/each}
        {#if syncCursorPercent !== null}
          <div
            aria-hidden="true"
            style:left={`${syncCursorPercent}%`}
            class={styles.cursor()}
          ></div>
        {/if}
      </div>
    </div>
  {/each}
  <ChartHoverTooltip payload={tooltip} />
</figure>
