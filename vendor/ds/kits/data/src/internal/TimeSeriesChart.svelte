<!-- Internal: the TimeSeries drawing, loaded lazily by TimeSeries.svelte (wave 5D). -->
<script lang="ts">
  import { Area, Axis, ChartCore as Chart, Grid, Point, Rect, Spline, Svg } from "layerchart/svg";
  import { curveLinear, curveMonotoneX, curveStepAfter } from "d3-shape";
  import { chartWindowPoints } from "../core/chart-time";
  import { TIME_TICK_CENTER_PX, VALUE_TICK_GAP_PX, timeSeriesSamples } from "../time-series";
  import { formatTimeTick, timeSeriesAreas, timeSeriesBars, timeSeriesAxisTicks } from "../time-series";
  import type { ChartCurve, ChartNumberFormat } from "../chart";
  import type { ResolvedTimeSeries } from "../time-series";

  interface Props {
    strokeWidth?: number;
    /** Points to plot, as `{ x, y }`. */
    data: readonly { x: number | Date; y: number }[];
    datasets: readonly ResolvedTimeSeries[];
    domain: [number, number];
    samples: readonly (number | Date)[];
    valueDomain?: [number, number];
    cursor?: number | Date;
    formatX?: (value: number | Date) => string;
    /** `area` fills to zero; `line` reads the data's own range. */
    variant: "line" | "area" | "stacked-area" | "bar";
    curve: ChartCurve;
    presentation: "full" | "minimal";
    barDomain: [number, number];
    /** Value-axis tick formatter. */
    format: ChartNumberFormat;
    /** Zero for an area, none for a line. */
    baseline: number | undefined;
    /** Drawing width in px. */
    width: number;
    /** Drawing height in px. */
    height: number;
    /** Plot padding in px. */
    padding: { top: number; right: number; bottom: number; left: number };
  }

  const { strokeWidth = 2, data, datasets, domain, samples, valueDomain, barDomain, cursor, formatX, variant, curve, presentation, format, baseline, width, height, padding }: Props = $props();
  const uid = $props.id();
  const clipId = `${uid}-plot`;
  // A lone reading can sit exactly at either end of the value axis.
  const sampleRadius = $derived(strokeWidth * 1.75);
  const overhang = $derived(samples.length === 1 && (variant === "line" || variant === "area") ? sampleRadius : 0);
  const plotDatasets = $derived(datasets.map(dataset => ({ ...dataset, data: chartWindowPoints(dataset.data, domain, point => +point.x) })));
  const plotSamples = $derived(timeSeriesSamples(plotDatasets));
  const bars = $derived(timeSeriesBars(plotDatasets, plotSamples));
  const areas = $derived(timeSeriesAreas(plotDatasets, plotSamples));
  const interpolation = $derived(curve === "smooth" ? curveMonotoneX : curveLinear);
  const dateTicks = $derived(timeSeriesAxisTicks(samples, domain, width - padding.left - padding.right, formatX));
  // React and GPUI ask the value scale for floor(h / 50) ticks, at least two; LayerChart's own
  // defaults round that count on the axis and fix the grid at four.
  const valueTickCount = $derived(Math.max(2, Math.floor((height - padding.top - padding.bottom) / 50)));
  const cursorPixel = $derived(cursor === undefined ? undefined : (+cursor - domain[0]) / (domain[1] - domain[0]) * (width - padding.left - padding.right));
</script>

<Chart
  ssr
  data={data as { x: number | Date; y: number }[]}
  x="x"
  y="y"
  yBaseline={baseline}
  xDomain={domain}
  xNice={false}
  yDomain={valueDomain ?? (variant === "bar" || variant === "stacked-area" ? barDomain : data.length === 0 ? [0, 1] : undefined)}
  yNice={valueDomain === undefined}
  {width}
  {height}
  tooltipContext={false}
  {padding}
>
  <Svg>
    {#if presentation === "full"}<Grid y yTicks={valueTickCount} />{/if}
    <defs><clipPath id={clipId}><rect y={-overhang} width={Math.max(1, width - padding.left - padding.right)} height={Math.max(1, height - padding.top - padding.bottom) + 2 * overhang} /></clipPath></defs>
    <g clip-path={`url(#${clipId})`}>
    {#each plotDatasets as dataset (dataset.id)}
      {@const shape = dataset.shape === "step" ? curveStepAfter : dataset.shape === "smooth" ? curveMonotoneX : dataset.shape === "linear" ? curveLinear : interpolation}
      <g data-chart-line={dataset.id} stroke-dasharray={dataset.dashed ? "4 3" : undefined}>
        {#if variant === "bar"}
          <Rect data={bars.find(series => series.id === dataset.id)?.data ?? []} x0="x" x1="x1" y0="y" y1="y1" fill={dataset.paint} data-chart-column />
        {:else if variant === "stacked-area"}
          {@const band = areas.find(series => series.id === dataset.id)?.data ?? []}
          <Area data={band} x="x" y0="y" y1="y1" defined={point => point.defined} curve={interpolation} fill={dataset.paint} fillOpacity={0.7} data-chart-area={dataset.id} />
          <Spline data={band} x="x" y="y1" defined={point => point.defined} curve={interpolation} stroke={dataset.paint} strokeWidth={strokeWidth} />
        {:else if variant === "area"}
          <Area data={dataset.data} y0={() => 0} curve={shape} fill={dataset.paint} fillOpacity={0.3} />
        {/if}
        {#if variant !== "bar" && variant !== "stacked-area"}
          {@const sample = dataset.data.length === 1 ? dataset.data[0] : undefined}
          {#if sample && Number.isFinite(sample.y)}
            <Point d={sample}>
              {#snippet children({ x, y })}
                <circle data-chart-sample cx={x} cy={y} r={sampleRadius} fill={dataset.paint} />
              {/snippet}
            </Point>
          {:else}
            <Spline data={dataset.data} curve={shape} stroke={dataset.paint} strokeWidth={strokeWidth} />
          {/if}
        {/if}
      </g>
    {/each}
    {#if cursorPixel !== undefined}
      <line data-chart-cursor x1={cursorPixel} x2={cursorPixel} y1={0} y2={height - padding.top - padding.bottom} stroke="var(--reddb-color-ink-muted)" stroke-dasharray="3 3" />
    {/if}
    </g>
    {#if presentation === "full"}
      <Axis placement="left" {format} ticks={valueTickCount} tickLength={VALUE_TICK_GAP_PX} tickMarks={false} />
      <Axis
        placement="bottom"
        ticks={dateTicks}
        tickOcclusion
        tickLabelProps={{ verticalAnchor: "middle", dy: TIME_TICK_CENTER_PX }}
        format={dateTicks ? value => formatX ? formatX(new Date(+value)) : formatTimeTick(value, dateTicks.length > 1 ? dateTicks : samples) : formatX}
      />
    {/if}
  </Svg>
</Chart>
