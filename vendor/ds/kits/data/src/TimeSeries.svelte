<!-- Line and area time series powered by LayerChart's SVG layer. -->
<script module lang="ts">
  export type { ChartCurve, ChartNumberFormat, ChartSeries, ChartSize, ChartLayout, ChartReadout, ChartHeight, ChartTimestamp, ChartTimeRange } from "./chart";
  export type { ChartLoading } from "./chart-loading";

  export type { TimeSeriesPoint, TimeSeriesDataset } from "./time-series";

  export type { TimeSeriesVariant } from "./time-series";
</script>

<script lang="ts">
  import Monitor from "./internal/Monitor.svelte";
  import { Skeleton } from "@reddb-io/design-system/base";
  import { tokenColor } from "@reddb-io/design-system/base/recipes";

  import type { TimeSeriesContract } from "./core/contracts/timeseries";

  import { quietControl } from "@reddb-io/design-system/base";
  import { timeSeriesPadding, formatTimeSample, nearestTimeIndex, timeSeriesBars, timeSeriesDatasets, timeSeriesDomain, timeSeriesSamples, timeSeriesValueDomain, type TimeSeriesPoint, type TimeSeriesDataset, type TimeSeriesVariant } from "./time-series";
  import {
    COMFORTABLE_CHART_RHYTHM,
    formatChartNumber,
    observeChartRhythm,
    type ChartNumberFormat,
    type ChartCurve,
    type ChartSeries,
    type ChartSize,
  } from "./chart";
  import { timeBrushResult, type TimeBrush, chartTimeRange, inTimeRange, chartTimeIndex, chartCursor } from "./core/chart-time";
  import { chartSurface, chartReadout, chartRows, chartHeightStyle, chartAdaptiveHeight } from "./chart-layout.variants";
  import { chartFigure } from "./chart.variants";
  import { timeSeriesEngine } from "./chart-engines";
  import { lazyChart } from "./chart-loader.svelte";
  import type { ChartLoading } from "./chart-loading";
  import ChartHoverTooltip from "./internal/ChartHoverTooltip.svelte";
  import type { ChartTooltipPayload } from "./core/chart-tooltip";
  import { useVizSync } from "./viz-sync";
  import type { VizPinnedPoint } from "./viz-core";
  import {
    buildComparisonPath,
    blurTimeExplorer,
    computeDirectLabels,
    computePlotBox,
    findComparisonValue,
    timeSeriesAnnouncement,
    timeSeriesReadings,
    projectXToPlot,
    projectYToPlot,
    toneStroke,
  } from "./core/timeseries-overlays";

  interface Props extends TimeSeriesContract {
    /** Called after a legend action changes hidden dataset ids. */
    onhiddenserieschange?: (ids: readonly string[]) => void;
    /** Reports linked inspection as an epoch timestamp, or null to clear it. */
    onactivexchange?: (value: number | null) => void;
    /** Commits a sample with a pointer press or Enter/Space, independently of hover inspection. */
    onselect?: (value: number) => void;
    /** Called when a user drags a brush-to-zoom range, or clears it with null. */
    onbrushchange?: (range: readonly [number, number] | null) => void;
    /** Extra classes, merged onto the chart's root `figure`. */
    class?: string;
  }

  let {
    data,
    timeRange,
    monitor,
    activeX = $bindable(),
    onactivexchange,
    onselect,
    onbrushchange,
    label = "Time series",
    variant = "line",
    curve = "smooth",
    presentation = "full",
    layout = "roomy",
    readout = "auto",
    size,
    hiddenSeries = $bindable([]),
    onhiddenserieschange,
    format = (value: number) => formatChartNumber(value),
    formatX,
    valueDomain,
    interactive,
    strokeWidth = 2, series = 1, color, palette,
    width,
    height,
    loading = "lazy",
    referenceLines,
    thresholdBands,
    annotations,
    comparisonData,
    directLabels = false,
    brushable,
    pinnable,
    class: className = "",
  }: Props = $props();

  const sync = useVizSync();
  let syncHoverX = $state<number | null>(null);
  let focusedSeries = $state<string | null>(null);
  let syncBrush = $state<readonly [number, number] | null>(null);
  let syncPinned = $state<VizPinnedPoint | null>(null);
  let localBrush = $state<readonly [number, number] | null>(null);
  let localPinned = $state<VizPinnedPoint | null>(null);
  let brushDrag = $state<TimeBrush | null>(null);

  $effect(() => {
    if (!sync) return;
    return sync.subscribe((snap) => {
      syncHoverX = snap.hoverX;
      focusedSeries = snap.focusedSeries;
      syncBrush = snap.brushRange;
      syncPinned = snap.pinnedPoint;
    });
  });

  $effect(() => {
    const source = label;
    return () => { sync?.setHoverX(null, source); };
  });

  const canBrush = $derived(brushable ?? Boolean(sync));
  const canPin = $derived(pinnable ?? Boolean(sync));
  const effectiveActiveX = $derived(activeX === undefined ? syncHoverX : activeX);
  const effectivePinned = $derived(sync ? syncPinned : localPinned);
  const effectiveTimeRange = $derived(timeRange ?? (sync ? syncBrush : localBrush) ?? undefined);

  const FALLBACK_WIDTH = 640;
  let box = $state<DOMRectReadOnly>();
  let plotBox = $state<DOMRectReadOnly>();
  let rhythm = $state(COMFORTABLE_CHART_RHYTHM);
  let probe = $state<HTMLElement>();
  let figure = $state<HTMLElement>();
  const chart = lazyChart(timeSeriesEngine, () => figure, () => loading);
  $effect(() => { if (!monitor && probe) return observeChartRhythm(probe, (next) => (rhythm = next)); });
  const datasets = $derived(timeSeriesDatasets(data, label, series, palette));
  const explores = $derived(interactive ?? (data.length > 0 && "data" in data[0]!));
  const legacyRows = $derived(explores ? 6 : 10);
  const ROWS = $derived(chartRows(layout, legacyRows, size));
  let keyboard = $state(false);
  let hoverPos = $state<{ x: number; y: number; localIndex: number } | null>(null);
  const visible = $derived(datasets.filter((dataset) => !hiddenSeries.includes(dataset.id)));
  const points = $derived(datasets.flatMap((dataset) => dataset.data));
  const viewport = $derived(chartTimeRange(effectiveTimeRange));
  const allSamples = $derived(timeSeriesSamples(datasets));
  const samples = $derived(viewport ? allSamples.filter(sample => inTimeRange(sample, viewport)) : allSamples);
  const bars = $derived(timeSeriesBars(datasets));
  const domain = $derived.by(() => {
    if (viewport) return viewport;
    const domain = timeSeriesDomain(allSamples);
    if (variant !== "bar") return domain;
    let low = Infinity, high = -Infinity;
    for (const series of bars) for (const bar of series.data) { low = Math.min(low, bar.x); high = Math.max(high, bar.x1); }
    return Number.isFinite(low) ? [low, high] as [number, number] : domain;
  });
  const fixedValues = $derived(timeSeriesValueDomain(valueDomain, variant !== "line"));
  const barDomain = $derived.by(() => {
    let low = 0, high = 0;
    for (const series of bars) for (const bar of series.data) { low = Math.min(low, bar.y, bar.y1); high = Math.max(high, bar.y, bar.y1); }
    return [low, high === low ? low + 1 : high] as [number, number];
  });
  const index = $derived(chartTimeIndex(samples, effectiveActiveX, sample => +sample));
  const sample = $derived(samples[index]);
  const sampleLabel = $derived(sample === undefined ? "No samples" : (formatX ?? formatTimeSample)(sample));
  // Zoom can hide an anchor without discarding it from the shared store.
  const visiblePin = $derived(effectivePinned && inTimeRange(effectivePinned.x, domain) ? effectivePinned : null);
  const readings = $derived(timeSeriesReadings(visible, sample, visiblePin, format));
  const announcement = $derived(timeSeriesAnnouncement(sampleLabel, readings));

  function inspect(value: number | null): void {
    if (!sync || activeX !== undefined) activeX = value;
    onactivexchange?.(value);
    sync?.setHoverX(value, label);
  }

  function toggle(id: string): void {
    hiddenSeries = hiddenSeries.includes(id) ? hiddenSeries.filter((value) => value !== id) : [...hiddenSeries, id];
    onhiddenserieschange?.(hiddenSeries);
  }

  function pointerDomainX(event: PointerEvent): { px: number; py: number; domX: number; nearestIdx: number } {
    const rect = (event.currentTarget as HTMLElement).getBoundingClientRect();
    const px = event.clientX - rect.left;
    const py = event.clientY - rect.top;
    const fraction = Math.max(0, Math.min(1, (px - padding.left) / Math.max(1, drawingWidth - padding.left - padding.right)));
    const domX = domain[0] + fraction * (domain[1] - domain[0]);
    const nearestIdx = nearestTimeIndex(samples, domX);
    return { px, py, domX, nearestIdx };
  }

  function explorePointer(event: PointerEvent, commit = false): void {
    if (event.isPrimary === false || (commit && event.button !== 0)) return;
    if (brushDrag && brushDrag.pointerId !== event.pointerId) return;
    if (samples.length === 0) return;
    keyboard = false;
    const { px, py, domX, nearestIdx } = pointerDomainX(event);
    hoverPos = { x: px, y: py, localIndex: nearestIdx };
    if (brushDrag) {
      brushDrag = { ...brushDrag, currentPx: px };
      return;
    }
    const value = +(samples[nearestIdx]!);
    if (commit && canBrush) {
      brushDrag = { pointerId: event.pointerId, startPx: px, currentPx: px, startX: domX };
    }
    if (explores || sync) inspect(value);
    if (commit && !canBrush) activateSample(nearestIdx);
  }

  function activateSample(index: number): void {
    const value = +samples[index]!;
    onselect?.(value);
    if (!canPin) return;
    const primary = visible[0];
    const y = primary?.samples.get(value);
    if (y !== undefined) {
      const pin: VizPinnedPoint = { x: value, y, label: (formatX ?? formatTimeSample)(samples[index]!), seriesId: primary?.id };
      if (sync) sync.togglePinnedPoint(pin);
      else localPinned = localPinned && Math.abs(localPinned.x - value) < 1e-6 ? null : pin;
    }
  }

  function finishBrush(event: PointerEvent): void {
    if (!brushDrag || brushDrag.pointerId !== event.pointerId) return;
    const drag = brushDrag;
    brushDrag = null;
    if (!samples.length) return;
    const { px, domX } = pointerDomainX(event);
    const next = timeBrushResult(drag, px, domX);
    if (next === "click") {
      activateSample(nearestTimeIndex(samples, drag.startX));
    } else if (next) {
      if (sync) sync.setBrushRange(next);
      else localBrush = next;
      onbrushchange?.(next);
    }
  }

  function clearZoom(): void {
    if (sync) sync.setBrushRange(null);
    else localBrush = null;
    onbrushchange?.(null);
  }

  const hoverTooltip = $derived.by<ChartTooltipPayload | null>(() => {
    if (!hoverPos || samples.length === 0) return null;
    const activeSample = explores || sync ? sample : samples[hoverPos.localIndex];
    if (activeSample === undefined) return null;
    const sampleX = +activeSample;
    const title = (formatX ?? formatTimeSample)(activeSample);
    const items = activeSample === sample
      ? [...readings]
      : timeSeriesReadings(visible, activeSample, visiblePin, format);
    const compVal = findComparisonValue(comparisonData, sampleX);
    if (compVal !== undefined) {
      const primaryVal = visible[0]?.samples.get(sampleX);
      const diffPct = primaryVal !== undefined && Math.abs(compVal) > 1e-9 ? ((primaryVal - compVal) / Math.abs(compVal)) * 100 : null;
      items.push({
        id: "__comparison",
        label: "Previous period",
        value: format(compVal),
        detail: diffPct !== null ? `${diffPct > 0 ? "+" : ""}${diffPct.toFixed(1)}%` : undefined,
        color: "var(--reddb-color-ink-muted)",
      });
    }
    return {
      x: hoverPos.x,
      y: hoverPos.y,
      containerWidth: drawingWidth,
      containerHeight: drawingHeight,
      title,
      subtitle: visiblePin ? `Compare vs ${visiblePin.label}` : undefined,
      items,
    };
  });

  function exploreKey(event: KeyboardEvent): void {
    if (!explores || samples.length === 0) return;
    if (event.key === "Escape") { brushDrag = null; hoverPos = null; inspect(null); return; }
    if ((canPin || onselect) && (event.key === "Enter" || event.key === " ")) {
      event.preventDefault();
      if (event.repeat || brushDrag) return;
      keyboard = true;
      activateSample(index);
      return;
    }
    const next = event.key === "Home" ? 0 : event.key === "End" ? samples.length - 1
      : ["ArrowRight", "ArrowUp"].includes(event.key) ? index + 1
      : ["ArrowLeft", "ArrowDown"].includes(event.key) ? index - 1 : undefined;
    if (next === undefined) return;
    event.preventDefault();
    keyboard = true;
    inspect(+samples[Math.max(0, Math.min(samples.length - 1, next))]!);
  }

  const drawingWidth = $derived(
    width ?? (box && box.width > 0 ? Math.floor(box.width) : FALLBACK_WIDTH),
  );
  const drawingHeight = $derived(Math.max(1, plotBox?.height ? Math.floor(plotBox.height) : typeof height === "number" ? height : Math.round(rhythm.row * ROWS)));
  // An area measures from zero, so its scale always holds zero; a line keeps
  // the data's own range, where a change is what it shows.
  const baseline = $derived(variant !== "line" ? 0 : undefined);
  const extremes = $derived.by(() => {
    let low = baseline ?? Infinity;
    let high = baseline ?? -Infinity;
    for (const point of points) {
      if (!Number.isFinite(point.y)) continue;
      low = Math.min(low, point.y);
      high = Math.max(high, point.y);
    }
    return Number.isFinite(low) ? [low, high] : [];
  });
  const padding = $derived(timeSeriesPadding(samples, domain, (fixedValues ?? (variant === "bar" || variant === "stacked-area" ? barDomain : extremes)).map(value => format(value)), formatX, rhythm.inset, presentation === "minimal"));

  const plotBoxRect = $derived(computePlotBox(drawingWidth, drawingHeight, padding));
  const yDomainResolved = $derived.by(() => {
    const src = fixedValues ?? (variant === "bar" || variant === "stacked-area" ? barDomain : extremes);
    const min = src[0] ?? 0;
    const max = src[1] ?? (min + 1);
    return { min, max: max === min ? min + 1 : max };
  });
  const comparisonPath = $derived(buildComparisonPath(comparisonData, domain, yDomainResolved, plotBoxRect));
  const directLabelItems = $derived(
    directLabels ? computeDirectLabels(visible, yDomainResolved, plotBoxRect, format) : [],
  );
  const pinnedLineX = $derived(
    visiblePin
      ? projectXToPlot(visiblePin.x, domain, plotBoxRect)
      : null,
  );
  const hasOverlays = $derived(
    Boolean(
      thresholdBands?.length ||
        referenceLines?.length ||
        annotations?.length ||
        comparisonPath ||
        directLabelItems.length ||
        pinnedLineX !== null ||
        brushDrag !== null,
    ),
  );

</script>

{#if monitor}
  <Monitor {monitor} {palette} {color} {data} {label} {series} {format} {formatX} {height} {strokeWidth} {loading} {valueDomain}
    class={className} active={effectiveActiveX == null ? null : +effectiveActiveX} onchange={inspect} />
{:else}
<figure
  bind:this={figure}
  data-ds-chart
  aria-busy={!chart.Engine || undefined}
  data-chart-loaded={chart.Engine ? "" : undefined}
  data-chart-kind="time-series"
  data-chart-variant={variant}
  data-chart-inspecting={chartCursor(effectiveActiveX, domain) !== undefined ? "" : undefined}
  data-chart-presentation={presentation}
  data-chart-layout={layout}
  data-chart-readout={readout}
  data-chart-series={series}
  data-chart-width={width === undefined ? "fluid" : "fixed"}
  bind:contentRect={box}
  role={explores ? "group" : "img"}
  aria-label={label}
  style:--color-primary={tokenColor(color, `var(--reddb-color-series-${series})`)}
  class={chartFigure({ series, fluid: width === undefined, class: `w-full overflow-hidden rounded-lg ${chartSurface({ fill: height === "fill" })} ${className}` })}
>
  <span
    bind:this={probe}
    data-chart-rhythm-probe
    aria-hidden="true"
    class="pointer-events-none invisible absolute start-0 top-0 h-[var(--reddb-spatial-control-height-md)] w-[var(--reddb-spatial-inset-sm)]"
  ></span>
  <!-- The conditional slider has a tab stop only while it exposes sample bounds and keyboard interaction. -->
  <!-- svelte-ignore a11y_no_noninteractive_tabindex -->
  <div
    data-chart-explorer
    data-chart-source={sync && explores ? label : undefined}
    bind:contentRect={plotBox}
    style:height={chartHeightStyle(layout, legacyRows, size, height)}
    role={explores ? "slider" : undefined}
    tabindex={explores && samples.length > 0 ? 0 : undefined}
    aria-label={explores ? `Explore ${label}` : undefined}
    aria-orientation={explores ? "horizontal" : undefined}
    aria-valuemin={explores ? 0 : undefined}
    aria-valuemax={explores ? Math.max(0, samples.length - 1) : undefined}
    aria-valuenow={explores ? index : undefined}
    aria-valuetext={explores ? announcement : undefined}
    class={`relative min-h-0 shrink-0 select-none focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-focus ${canBrush ? "cursor-crosshair" : ""} ${height === "fill" ? "flex-1" : chartAdaptiveHeight(layout, legacyRows, size, height)}`}
    onpointermove={(event) => explorePointer(event)}
    onpointerdown={(event) => explorePointer(event, true)}
    onpointerup={finishBrush}
    onpointercancel={() => { hoverPos = null; brushDrag = null; sync?.setHoverX(null, label); }}
    ondblclick={() => clearZoom()}
    onpointerleave={() => { hoverPos = null; brushDrag = null; if (sync) sync.setHoverX(null, label); }}
    onkeydown={exploreKey}
    onblur={event => { keyboard = false; hoverPos = null; brushDrag = null; blurTimeExplorer(event, sync, label); }}
  >
    {#if chart.Engine}
      {@const Engine = chart.Engine}
      <Engine {strokeWidth} data={points} datasets={visible} {variant} {curve} {presentation} {format} {formatX} {baseline} {domain} {samples} valueDomain={fixedValues} {barDomain} cursor={explores || sync ? chartCursor(effectiveActiveX, domain) : (hoverPos && samples[hoverPos.localIndex] !== undefined ? chartCursor(+samples[hoverPos.localIndex]!, domain) : undefined)} width={drawingWidth} height={drawingHeight} {padding} />
    {:else}
    <!-- The drawing's own height before it exists: `height`, or ROWS of the
         Density's control height — the length the probe reads once mounted —
         so the swap to the engine moves nothing (CLS 0) at every stop. -->
    <div
      data-chart-placeholder
      aria-hidden="true"
      class="h-full w-full"
    ><Skeleton shape={variant === "bar" ? "column" : variant === "line" ? "line" : "area"} class="h-full max-w-none" /></div>
    {/if}
    {#if hasOverlays}
      <svg
        data-chart-overlays
        aria-hidden="true"
        width={drawingWidth}
        height={drawingHeight}
        viewBox={`0 0 ${drawingWidth} ${drawingHeight}`}
        class="pointer-events-none absolute inset-0 h-full w-full overflow-visible"
      >
        {#if thresholdBands}
          {#each thresholdBands as band (band.id)}
            {@const yTop = projectYToPlot(Math.max(band.from, band.to), yDomainResolved, plotBoxRect)}
            {@const yBot = projectYToPlot(Math.min(band.from, band.to), yDomainResolved, plotBoxRect)}
            <rect
              x={plotBoxRect.left}
              y={Math.max(plotBoxRect.top, yTop)}
              width={plotBoxRect.width}
              height={Math.max(0, Math.min(plotBoxRect.bottom, yBot) - Math.max(plotBoxRect.top, yTop))}
              fill={toneStroke(band.tone)}
              fill-opacity="0.11"
            />
            {#if band.label}
              <text
                x={plotBoxRect.right - 6}
                y={Math.max(plotBoxRect.top + 11, yTop + 12)}
                text-anchor="end"
                fill={toneStroke(band.tone)}
                class="font-code text-caption font-medium"
              >
                {band.label}
              </text>
            {/if}
          {/each}
        {/if}

        {#if comparisonPath}
          <path
            data-chart-comparison-line
            d={comparisonPath}
            fill="none"
            stroke="var(--reddb-color-ink-muted)"
            stroke-width="1.5"
            stroke-dasharray="4 4"
            stroke-opacity="0.65"
          />
        {/if}

        {#if referenceLines}
          {#each referenceLines as line (line.id)}
            {@const y = projectYToPlot(line.value, yDomainResolved, plotBoxRect)}
            {#if y >= plotBoxRect.top - 4 && y <= plotBoxRect.bottom + 4}
              <line
                x1={plotBoxRect.left}
                x2={plotBoxRect.right}
                y1={y}
                y2={y}
                stroke={toneStroke(line.tone)}
                stroke-width="1.25"
                stroke-dasharray={line.dashed === false ? undefined : "5 4"}
                stroke-opacity="0.85"
              />
              <text
                x={plotBoxRect.left + 6}
                y={Math.max(plotBoxRect.top + 10, y - 4)}
                fill={toneStroke(line.tone)}
                class="font-code text-caption font-medium"
              >
                {line.label}
              </text>
            {/if}
          {/each}
        {/if}

        {#if annotations}
          {#each annotations as note (note.id)}
            {#if note.x >= domain[0] && note.x <= domain[1]}
              {@const ax = projectXToPlot(note.x, domain, plotBoxRect)}
              <line
                x1={ax}
                x2={ax}
                y1={plotBoxRect.top}
                y2={plotBoxRect.bottom}
                stroke={toneStroke(note.tone)}
                stroke-width="1"
                stroke-dasharray="2 3"
                stroke-opacity="0.8"
              />
              <circle cx={ax} cy={plotBoxRect.top + 4} r="3" fill={toneStroke(note.tone)} />
              <text
                x={ax + 5}
                y={plotBoxRect.top + 12}
                fill={toneStroke(note.tone)}
                class="font-code text-caption font-medium"
              >
                {note.label}
              </text>
            {/if}
          {/each}
        {/if}

        {#if pinnedLineX !== null}
          <line
            data-chart-pin-line
            x1={pinnedLineX}
            x2={pinnedLineX}
            y1={plotBoxRect.top}
            y2={plotBoxRect.bottom}
            stroke="var(--reddb-color-primary)"
            stroke-width="1.5"
            stroke-dasharray="3 2"
          />
          <rect
            x={pinnedLineX - 8}
            y={plotBoxRect.top}
            width="16"
            height="14"
            rx="3"
            fill="var(--reddb-color-primary)"
          />
          <text
            x={pinnedLineX}
            y={plotBoxRect.top + 10}
            text-anchor="middle"
            fill="var(--reddb-color-on-primary)"
            class="font-code text-caption font-bold"
          >
            A
          </text>
        {/if}

        {#if brushDrag}
          {@const bx = Math.min(brushDrag.startPx, brushDrag.currentPx)}
          {@const bw = Math.abs(brushDrag.currentPx - brushDrag.startPx)}
          <rect
            data-chart-brush
            x={bx}
            y={plotBoxRect.top}
            width={bw}
            height={plotBoxRect.height}
            fill="var(--reddb-color-primary)"
            fill-opacity="0.16"
            stroke="var(--reddb-color-primary)"
            stroke-width="1"
          />
        {/if}

        {#if directLabelItems.length > 0}
          {#each directLabelItems as item (item.id)}
            <text
              x={item.x}
              y={item.y}
              text-anchor="end"
              dominant-baseline="middle"
              fill={item.color}
              stroke="var(--reddb-color-background)"
              stroke-width="3"
              paint-order="stroke"
              class="font-code text-caption font-medium numeric"
            >
              {item.label} {item.valueText}
            </text>
          {/each}
        {/if}
      </svg>
    {/if}
    <ChartHoverTooltip payload={hoverTooltip} />
  </div>
  {#if explores}
    <div data-chart-legend aria-label={`${label} series`} class="flex flex-wrap gap-[var(--reddb-spatial-gap-sm)]">
      {#each datasets as dataset (dataset.id)}
        <button type="button" aria-pressed={!hiddenSeries.includes(dataset.id)} data-chart-legend-item={dataset.id}
          class={quietControl({ ink: "foreground", class: "inline-flex min-h-[var(--reddb-spatial-control-height-sm)] min-w-[var(--reddb-spatial-target-min)] max-w-full items-center justify-center gap-[var(--reddb-spatial-gap-sm)] rounded-md px-[var(--reddb-spatial-gap-sm)] aria-[pressed=false]:text-ink-muted" })}
          onpointerenter={() => sync?.setFocusedSeries(dataset.id)}
          onpointerleave={() => sync?.setFocusedSeries(null)}
          onfocus={() => sync?.setFocusedSeries(dataset.id)}
          onblur={() => sync?.setFocusedSeries(null)}
          onclick={() => toggle(dataset.id)}>
          <span aria-hidden="true" class={`size-[var(--reddb-spatial-gap-md)] rounded-full border border-current ${hiddenSeries.includes(dataset.id) ? "bg-transparent" : "bg-current"}`} style:color={dataset.paint}></span>
          <span class="text-caption">{dataset.label}</span>
        </button>
      {/each}
    </div>
    <div data-chart-tooltip aria-live={keyboard ? "polite" : "off"} class={readout === "hidden" ? "sr-only" : `flex shrink-0 min-h-[var(--reddb-spatial-control-height-md)] flex-wrap items-center gap-x-[var(--reddb-spatial-layout-gap-sm)] gap-y-[var(--reddb-spatial-gap-sm)] text-caption text-ink-muted numeric ${chartReadout(layout, readout)}`}>
      <span data-chart-sample>{sampleLabel}</span>
      {#each readings as reading (reading.id)}
        <span data-chart-reading={reading.id} class:underline={focusedSeries === reading.id}>
          {reading.label} <strong class="font-medium text-foreground">{reading.value}</strong>
          {#if reading.detail}<span data-chart-pin-detail>{reading.detail}</span>{/if}
        </span>
      {/each}
      {#if visible.length === 0}<span>All series hidden. Use the legend to restore them.</span>{/if}
    </div>
  {/if}
</figure>
{/if}
