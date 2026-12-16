<script lang="ts">
  import { Button, Icon } from "@reddb-io/design-system/base";
  import { lazyChart } from "../chart-loader.svelte";
  import { timeSeriesEngine } from "../chart-engines";
  import { formatChartNumber } from "../chart";
  import { monitorTime, monitorAge, monitorFrame, monitorGeometry, monitorIndex, monitorRead, type MonitorFrame, type MonitorOptions } from "../core/monitor";
  import { fitLegend } from "./fit-legend";
  import { monitorStyles } from "../monitor.variants";
  import type { TimeSeriesContract } from "../core/contracts/timeseries";

  let { monitor, palette, color, data, label = "Trend", series = 1, format = formatChartNumber, formatX = monitorTime,
    valueDomain, height, strokeWidth = 1.5, loading = "lazy", class: extra, active, onchange }:
    TimeSeriesContract & { monitor: MonitorOptions; class?: string; active: number | null; onchange: (x: number | null) => void } = $props();
  let figure = $state<HTMLElement>();
  let width = $state(300);
  let paused = $state(false);
  let frozen = $state.raw<MonitorFrame>();
  let now = $state(0);
  const chart = lazyChart(timeSeriesEngine, () => figure, () => loading);
  const latest = $derived(monitorFrame(data, monitor, label, series, palette, color));
  const frame = $derived(frozen ?? latest);
  const h = $derived(typeof height === "number" ? height : monitor.view === "sparkline" ? 72 : monitor.view === "inspector" ? 120 : 220);
  const g = $derived(monitorGeometry(frame, monitor, width, h, valueDomain));
  const i = $derived(monitorIndex(frame.samples, active));
  const stamp = $derived(frame.samples[i] ?? 0);
  const rows = $derived(monitorRead(frame, stamp, format));
  const count = $derived(g.placement === "off" ? "" : (frame.counts.get(stamp) ?? "—") + " " + (monitor.countLabel ?? "units"));
  const time = $derived(formatX(new Date(stamp)));
  const text = $derived([time, count, ...g.placement === "only" ? [] : rows.map(r => r.label + " " + r.value + " " + (monitor.unit ?? ""))].filter(Boolean).join(", "));
  const s = $derived(monitorStyles({ axes: !g.card, overflow: monitor.legendOverflow ?? "scroll" }));
  const pos = $derived((stamp - g.domain[0]) / (g.domain[1] - g.domain[0]) * 100);
  function select(value: number | null) {
    if (value !== null && !frozen) frozen = frame;
    if (value === null && !paused) frozen = undefined;
    onchange(value);
  }
  function pointer(event: PointerEvent & { currentTarget: HTMLInputElement }) {
    const rect = event.currentTarget.getBoundingClientRect();
    const x = g.domain[0] + (event.clientX - rect.left) / rect.width * (g.domain[1] - g.domain[0]);
    select(frame.samples[monitorIndex(frame.samples, x)] ?? null);
  }
  $effect(() => {
    if (!monitor.showPause) paused = false;
    if (!paused && active === null) frozen = undefined;
  });
  $effect(() => {
    if (!monitor.showAge || monitor.now !== undefined) return;
    now = Date.now();
    const timer = setInterval(() => now = Date.now(), 1000);
    return () => clearInterval(timer);
  });
</script>

<figure bind:this={figure} data-monitor={monitor.view} data-chart-kind="time-series" aria-label={label} class={s.root({ class: extra })}>
  <figcaption class={s.header()}>
    <span data-monitor-title class={s.title()} title={label}>
      {#if monitor.titleIcon}<Icon icon={monitor.titleIcon} size="text" />{/if}
      <span class={s.titleText()}>{label}</span>
    </span>
    {#if frame.samples.length}
      <!-- svelte-ignore a11y_no_noninteractive_tabindex (the named overflow region supports keyboard scrolling) -->
      <span use:fitLegend={monitor.legendOverflow} class={s.legend()} data-monitor-legend={monitor.legendOverflow ?? "scroll"}
        role="region" aria-label={text} title={text} tabindex={monitor.legendOverflow === "truncate" ? undefined : 0}>
        {#if count}
          <span class={s.reading()} title={count}>
            {#if monitor.countIcon}<Icon icon={monitor.countIcon} size="text" />{frame.counts.get(stamp) ?? "—"}
            {:else}<span class={s.name()}>{count}</span>{/if}
          </span>
        {/if}
        {#if g.placement !== "only"}
          {#each rows as row (row.id)}
            {@const icon = monitor.icons?.[row.id]}
            <span data-chart-reading={row.id} class={s.reading()} style:color={row.paint} title={row.label + " " + row.value + " " + (monitor.unit ?? "")}>
              {#if icon}<Icon {icon} size="text" />{:else}<span class={s.name()}>{row.label}</span>{/if}
              <span class={s.name()}>{row.value}{g.card && rows.length <= 2 && monitor.unit ? " " + monitor.unit : ""}</span>
            </span>
          {/each}
          {#if g.card && rows.length > 2 && monitor.unit}<span class={s.name()}>{monitor.unit}</span>{/if}
        {/if}
        <span data-more aria-hidden="true" class={s.more()}>…</span>
      </span>
    {/if}
  </figcaption>
  {#if !frame.samples.length}
    <span class={s.footer()}>No samples</span>
  {:else}
    {#if !g.card}<div class={s.footer()}>{g.placement === "only" ? monitor.countLabel : monitor.unit}</div>{/if}
    <div class={s.plot()} bind:clientWidth={width} style:height={g.total + "px"}>
      {#if !g.card && g.placement !== "only"}
        <div aria-hidden="true" class={s.axis()}>
          {#each g.ticks as tick}
            <div class={s.line()} style:top={(1 - tick.fraction) * h + "px"}><span class={s.label()}>{tick.value}</span></div>
          {/each}
        </div>
      {/if}
      {#if g.separate}<span class={s.lane()} style:bottom={g.lane + "px"}>{monitor.countLabel}</span>{/if}
      {#if g.columns.length}
        <svg class={s.matrix()} aria-hidden="true" width="100%" height={g.lane || h}>
          {#each g.columns as column}
            <path d={column.path} data-devices={column.count} transform={"translate(" + column.x + "," + (g.lane || h) + ")"}
              fill-opacity={active !== null && column.sample === i ? 1 : g.placement === "overlay" ? 0.23 : 0.62} />
          {/each}
        </svg>
      {/if}
      {#if chart.Engine && g.placement !== "only"}
        {@const Engine = chart.Engine}
        <Engine data={frame.datasets.flatMap(d => d.data)} datasets={frame.datasets} variant="line" curve="linear" presentation="minimal"
          {format} {strokeWidth} baseline={undefined} domain={g.domain} samples={frame.samples} valueDomain={g.y}
          barDomain={g.y} width={width} height={h} padding={{ top: 0, left: 0, right: 0, bottom: 0 }} />
      {/if}
      <input type="range" class={s.control()} data-chart-explorer min="0" max={frame.samples.length - 1} value={i}
        aria-label={"Explore " + label} aria-valuetext={text}
        onpointermove={pointer} onpointerdown={pointer} oninput={e => select(frame.samples[e.currentTarget.valueAsNumber] ?? null)}
        onpointerleave={e => { if (e.pointerType === "mouse") select(null); }}
        onkeydown={e => { if (e.key === "Escape") select(null); }} onblur={() => select(null)} />
      {#if active !== null}<span aria-hidden="true" class={s.cursor()} style:left={pos + "%"}></span>{/if}
    </div>
    {#if !g.card}
      <div class={s.times()}>{#each [0, 0.25, 0.5, 0.75, 1] as f}<span>{formatX(new Date(g.domain[0] + (g.domain[1] - g.domain[0]) * f))}</span>{/each}</div>
    {/if}
    {#if monitor.showTime || monitor.showAge || monitor.showPause}
      <footer class={s.footer()}>
        {#if monitor.showTime}<span data-clock>{time}</span>{/if}
        {#if monitor.showAge}<span data-age>{monitorAge(monitor.now ?? now, stamp)}s ago</span>{/if}
        {#if monitor.showPause}
          <Button size="sm" variant="ghost" class="ms-auto" onclick={() => { paused = !paused; frozen = paused ? frame : undefined; onchange(null); }}>
            {(monitor.pauseLabels ?? ["Pause", "Resume"])[paused ? 1 : 0]}
          </Button>
        {/if}
      </footer>
    {/if}
  {/if}
</figure>
