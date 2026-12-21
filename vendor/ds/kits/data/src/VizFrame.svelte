<!--
  Canonical Data Visualization envelope.
  Spec-backed via `packages/catalogue/specs/data/viz-frame.spec.json` for 3-way
  Svelte × React × GPUI parity, with built-in analytical toolbar (Linear/Log/Norm,
  Chart/Table toggle, SVG/CSV export), Live/Paused stream pill, density-aware
  summary stats, and automatic VizSyncGroup integration.
-->
<script lang="ts">
  import { setContext, type Snippet } from "svelte";
  import { CONTROL_SIZE_CONTEXT, Icon, LoadingIndicator, quietControl } from "@reddb-io/design-system/base";
  import { scrollShadow } from "@reddb-io/design-system/base/recipes";
  import { chartActionTarget } from "./internal/frame-control-classes";
  import { vizFrame, type VizFrameSurface } from "./viz-frame.variants";
  import {
    formatCompactNumber,
    type CompactUnit,
    type VizScaleMode,
    type VizState,
    type VizSummaryStats,
  } from "./viz-core";
  import {
    downloadTextFile,
    exportStageSvg,
    serializeVizCsv,
    slugifyFilename,
    vizTableColumns,
    type VizTableRow,
  } from "./core/viz-export";
  import { useVizSync } from "./viz-sync";

  export interface Props {
    /** Visible heading and accessible region name for the visualization. */
    title: string;
    /** Optional supporting context shown below the title. */
    subtitle?: string;
    /** Surface chrome treatment (`"card"` raised panel or `"bare"` embedded layout). */
    surface?: VizFrameSurface;
    /** Lifecycle state controlling whether the stage renders data or a status panel. */
    state?: VizState;
    /** Optional custom message displayed for `loading`, `empty`, `error`, or `truncated` states. */
    stateMessage?: string;
    /** Enables built-in Linear / Log / Normalized scale controls in the header toolbar. */
    showScaleToggle?: boolean;
    /** Active analytical scale mode (`"linear"`, `"log"`, or `"normalized"`). Syncs with VizSyncGroup when omitted. */
    scaleMode?: VizScaleMode;
    /** Called when the user switches analytical scale mode. */
    onscalemodechange?: (mode: VizScaleMode) => void;
    /** Optional tabular representation enabling a 1-click Chart ↔ Table view toggle and CSV export. */
    tableRows?: readonly VizTableRow[];
    /** Enables 1-click SVG / CSV download actions in the header toolbar. */
    exportable?: boolean;
    /** Displays a live streaming status pill (`Live` / `Paused · +N`) in the header. */
    live?: boolean;
    /** Whether the live stream viewport is currently paused (e.g. during hover inspection). */
    streamPaused?: boolean;
    /** Number of buffered observations waiting while the stream is paused. */
    pendingCount?: number;
    /** Called when the user toggles pause/resume on the live stream pill. */
    onstreampausedchange?: (streamPaused: boolean) => void;
    /** Previous callback, used only when onstreampausedchange is absent. @deprecated Use `onstreampausedchange` instead. */
    ontogglepause?: () => void;
    /** Optional summary statistics (`min`, `avg`, `p95`, `max`) rendered in the frame footer. */
    stats?: VizSummaryStats | null;
    /** Formatting unit applied to `stats` values (`"number"`, `"bytes"`, `"duration-ms"`, `"percent"`). */
    statsUnit?: CompactUnit;
    /** Tight wallboard/NOC chrome with single-line header, `inset-sm`, and zero nested chart inset. */
    compact?: boolean;
    /** Enables a 1-click fullscreen high-resolution expand toggle in the frame toolbar (`Esc` closes). */
    expandable?: boolean;
    /** Controlled or bindable expanded state when `expandable` is enabled. */
    expanded?: boolean;
    /** Called when the user toggles the expanded high-resolution view. */
    onexpandedchange?: (expanded: boolean) => void;
    /** Additional utility classes merged onto the frame root. */
    class?: string;
    /** Optional header action controls (layout toggles, zoom, filters). */
    toolbar?: Snippet;
    /** Optional interactive legend or active focus readout below the stage. */
    legend?: Snippet;
    /** Optional provenance, sample count, or metadata footer. */
    footer?: Snippet;
    /** Primary visualization content rendered inside the stage. */
    children?: Snippet;
  }

  let {
    title,
    subtitle,
    surface = "card",
    state: vizState = "ready",
    stateMessage,
    showScaleToggle = false,
    scaleMode = $bindable(),
    onscalemodechange,
    tableRows,
    exportable = false,
    live = false,
    streamPaused = false,
    pendingCount = 0,
    onstreampausedchange,
    ontogglepause,
    stats = null,
    statsUnit = "number",
    compact = false,
    expandable = false,
    expanded = $bindable(),
    onexpandedchange,
    class: className = "",
    toolbar,
    legend,
    footer,
    children,
  }: Props = $props();

  // Caller-supplied toolbar and footer controls inherit compact `sm` chrome sizing.
  setContext(CONTROL_SIZE_CONTEXT, "sm");
  const sync = useVizSync();
  let syncScale = $state<VizScaleMode>("linear");
  let localScale = $state<VizScaleMode>("linear");
  let localExpanded = $state(false);
  let viewMode = $state<"chart" | "table">("chart");
  let stageEl = $state<HTMLElement>();

  $effect(() => {
    if (!sync) return;
    return sync.subscribe((snap) => {
      syncScale = snap.scaleMode;
    });
  });

  const activeScale = $derived<VizScaleMode>(scaleMode ?? (sync ? syncScale : localScale));
  const isExpanded = $derived(expanded ?? localExpanded);
  const styles = $derived(vizFrame({ surface, compact: compact && !isExpanded }));
  const tableColumns = $derived(tableRows ? vizTableColumns(tableRows) : []);
  const hasTable = $derived(Boolean(tableRows && tableRows.length > 0));
  const hasBuiltInControls = $derived(live || showScaleToggle || hasTable || exportable || expandable);

  function toggleExpanded(next?: boolean): void {
    const value = next ?? !isExpanded;
    localExpanded = value;
    if (expanded !== undefined) expanded = value;
    onexpandedchange?.(value);
  }

  function selectScale(next: VizScaleMode): void {
    localScale = next;
    if (scaleMode !== undefined) scaleMode = next;
    sync?.setScaleMode(next);
    onscalemodechange?.(next);
  }

  function handleExportSvg(): void {
    exportStageSvg(stageEl, slugifyFilename(title, "svg"));
  }

  function handleExportCsv(): void {
    if (!tableRows || tableRows.length === 0) return;
    downloadTextFile(slugifyFilename(title, "csv"), serializeVizCsv(tableRows), "text/csv;charset=utf-8");
  }

  const defaultMessage = $derived.by(() => {
    switch (vizState) {
      case "loading":
        return "Loading visualization…";
      case "empty":
        return "No data available for this query.";
      case "error":
        return "Unable to render visualization.";
      case "truncated":
        return "Showing downsampled view for large dataset.";
      default:
        return "";
    }
  });

  const resolvedMessage = $derived(stateMessage ?? defaultMessage);
</script>

<svelte:window
  onkeydown={(e) => {
    if (e.key === "Escape" && isExpanded) toggleExpanded(false);
  }}
/>

{#if isExpanded}
  <button
    type="button"
    aria-label={`Close expanded ${title}`}
    onclick={() => toggleExpanded(false)}
    class={quietControl({ class: "fixed inset-0 z-[var(--reddb-layer-modal)] border-0 bg-scrim p-0" })}
  ></button>
{/if}

<section
  data-viz-frame
  data-viz-surface={surface}
  data-viz-compact={compact ? "" : undefined}
  data-viz-expanded={isExpanded ? "" : undefined}
  data-viz-state={vizState}
  data-viz-scale={activeScale}
  data-viz-view={viewMode}
  aria-label={title}
  class={styles.root({
    class: isExpanded
      ? `fixed inset-[var(--reddb-spatial-inset-md)] z-[var(--reddb-layer-modal)] h-auto w-auto shadow-elevation-overlay ${className}`
      : className,
  })}
>
  <header class={styles.header()}>
    <div class={styles.heading()}>
      <div class="flex flex-row items-center gap-[var(--reddb-spatial-gap-sm)] min-w-0">
        <h3 class={styles.title()}>{title}</h3>
        {#if live}
          <button
            type="button"
            data-viz-live-pill
            data-paused={streamPaused ? "" : undefined}
            aria-pressed={streamPaused}
            onclick={() => onstreampausedchange ? onstreampausedchange(!streamPaused) : ontogglepause?.()}
            class={quietControl({
              ink: "foreground",
              class: `${chartActionTarget} inline-flex items-center gap-1.5 rounded-full border px-[var(--reddb-spatial-inset-sm)] py-0.5 text-caption font-medium numeric ${
                streamPaused
                  ? "border-feedback-warning-border bg-feedback-warning-surface text-feedback-warning-foreground"
                  : "border-feedback-success-border bg-feedback-success-surface text-feedback-success-foreground"
              }`,
            })}
          >
            <span
              aria-hidden="true"
              class={`inline-block size-1.5 rounded-full ${
                streamPaused ? "bg-feedback-warning-fill" : "bg-feedback-success-fill motion-safe:animate-pulse reddb-motion-loop"
              }`}
            ></span>
            {#if streamPaused}
              Paused{pendingCount > 0 ? ` · +${pendingCount}` : ""}
            {:else}
              Live
            {/if}
          </button>
        {/if}
      </div>
      {#if subtitle}
        <p class={styles.subtitle()}>{subtitle}</p>
      {/if}
    </div>
    {#if toolbar || hasBuiltInControls}
      <div class={styles.toolbar()}>
        {#if showScaleToggle}
          <div
            role="group"
            aria-label="Scale mode"
            class="inline-flex items-center rounded-md border border-muted bg-elevation-sunken-surface p-0.5 text-caption"
          >
            {#each [
              ["linear", "Lin"],
              ["log", "Log"],
              ["normalized", "%"],
            ] as const as [mode, label]}
              <button
                type="button"
                aria-pressed={activeScale === mode}
                onclick={() => selectScale(mode)}
                class={quietControl({
                  ink: activeScale === mode ? "foreground" : "muted",
                  class: `${chartActionTarget} rounded-sm px-1.5 py-0.5 font-code text-caption ${
                    activeScale === mode ? "bg-elevation-raised-surface" : ""
                  }`,
                })}
              >
                {label}
              </button>
            {/each}
          </div>
        {/if}
        {#if hasTable}
          <div
            role="group"
            aria-label="Visualization view"
            class="inline-flex items-center rounded-md border border-muted bg-elevation-sunken-surface p-0.5 text-caption"
          >
            <button
              type="button"
              aria-pressed={viewMode === "chart"}
              onclick={() => (viewMode = "chart")}
              class={quietControl({
                ink: viewMode === "chart" ? "foreground" : "muted",
                class: `${chartActionTarget} rounded-sm px-1.5 py-0.5 text-caption ${
                  viewMode === "chart" ? "bg-elevation-raised-surface" : ""
                }`,
              })}
            >
              Chart
            </button>
            <button
              type="button"
              aria-pressed={viewMode === "table"}
              onclick={() => (viewMode = "table")}
              class={quietControl({
                ink: viewMode === "table" ? "foreground" : "muted",
                class: `${chartActionTarget} rounded-sm px-1.5 py-0.5 text-caption ${
                  viewMode === "table" ? "bg-elevation-raised-surface" : ""
                }`,
              })}
            >
              Table
            </button>
          </div>
        {/if}
        {#if exportable}
          <div class="inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] text-caption">
            <button
              type="button"
              onclick={handleExportSvg}
              class={quietControl({ ink: "muted", class: `${chartActionTarget} rounded-sm border border-muted bg-elevation-sunken-surface px-1.5 py-0.5 text-caption` })}
              aria-label={`Export ${title} as SVG`}
            >
              SVG
            </button>
            {#if hasTable}
              <button
                type="button"
                onclick={handleExportCsv}
                class={quietControl({ ink: "muted", class: `${chartActionTarget} rounded-sm border border-muted bg-elevation-sunken-surface px-1.5 py-0.5 text-caption` })}
                aria-label={`Export ${title} as CSV`}
              >
                CSV
              </button>
            {/if}
          </div>
        {/if}
        {#if toolbar}
          {@render toolbar()}
        {/if}
        {#if expandable}
          <button
            type="button"
            data-viz-expand
            aria-pressed={isExpanded}
            aria-label={isExpanded ? `Collapse ${title}` : `Expand ${title} to full screen`}
            onclick={() => toggleExpanded()}
            class={quietControl({
              ink: isExpanded ? "foreground" : "muted",
              class: `${chartActionTarget} rounded-sm border border-muted bg-elevation-sunken-surface px-1.5 py-0.5 font-code text-caption leading-tight`,
            })}
          >
            {#if isExpanded}×{:else}<Icon icon="maximize" size="xs" />{/if}
          </button>
        {/if}
      </div>
    {/if}
  </header>

  <div bind:this={stageEl} class={styles.stage()}>
    {#if vizState === "ready" || vizState === "truncated"}
      {#if vizState === "truncated"}
        <div role="status" class={styles.notice()}>
          <span>{resolvedMessage}</span>
        </div>
      {/if}
      {#if viewMode === "table" && tableRows && tableRows.length > 0}
        <div class="max-h-72 overflow-auto rounded-md border border-muted bg-elevation-sunken-surface" {@attach scrollShadow}>
          <table class="w-full border-collapse text-left text-caption numeric">
            <!-- Its rows take no Density role: the scroll shadow comes in over the first row, measured. -->
            <thead class="reddb-scroll-shadow sticky top-0 bg-elevation-raised-surface text-ink-muted">
              <tr>
                <th class="border-b border-b-transparent px-2.5 py-1.5 relative after:pointer-events-none after:absolute after:inset-x-0 after:bottom-0 after:h-px after:bg-muted font-medium">Label</th>
                {#each tableColumns as col}
                  <th class="border-b border-b-transparent px-2.5 py-1.5 relative after:pointer-events-none after:absolute after:inset-x-0 after:bottom-0 after:h-px after:bg-muted text-right font-medium">{col}</th>
                {/each}
              </tr>
            </thead>
            <tbody>
              {#each tableRows as row}
                <tr class="border-b border-muted last:border-b-0 hover:bg-state-hover">
                  <td class="px-2.5 py-1 font-medium text-foreground">{row.label}</td>
                  {#each tableColumns as col}
                    <td class="px-2.5 py-1 text-right font-code text-ink-muted">
                      {row.values[col] ?? "—"}
                    </td>
                  {/each}
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {:else}
        {@render children?.()}
      {/if}
    {:else if vizState === "loading"}
      <div role="status" aria-busy="true" class={styles.state()}>
        <LoadingIndicator label={resolvedMessage} size="sm" />
      </div>
    {:else}
      <div role={vizState === "error" ? "alert" : "status"} class={styles.state()}>
        <span>{resolvedMessage}</span>
      </div>
    {/if}
  </div>

  {#if legend}
    <div class={styles.legend()}>
      {@render legend()}
    </div>
  {/if}

  {#if footer || stats}
    <footer class={styles.footer()}>
      {#if stats}
        <div
          data-viz-stats-footer
          class="flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-lg)] font-code text-caption numeric text-ink-muted"
        >
          <span>min <strong class="text-foreground">{formatCompactNumber(stats.min, statsUnit)}</strong></span>
          <span>avg <strong class="text-foreground">{formatCompactNumber(stats.avg, statsUnit)}</strong></span>
          <span>p95 <strong class="text-foreground">{formatCompactNumber(stats.p95, statsUnit)}</strong></span>
          <span>max <strong class="text-foreground">{formatCompactNumber(stats.max, statsUnit)}</strong></span>
        </div>
      {/if}
      {#if footer}
        {@render footer()}
      {/if}
    </footer>
  {/if}
</section>
