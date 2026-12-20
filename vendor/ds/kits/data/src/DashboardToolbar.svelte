<!--
  Responsive command toolbar for real-time NOC/wallboard dashboards:
  live stream indicator, faceted cross-filters, refresh cadence, pause toggle,
  and TV fullscreen switch (3-way Svelte × React × GPUI parity).
-->
<script lang="ts">
  import { setContext, untrack, type Snippet } from "svelte";
  import { CONTROL_SIZE_CONTEXT, Heading, quietControl, type SectionHeadingLevel } from "@reddb-io/design-system/base";
  import { dashboardToolbar, type DashboardToolbarSize } from "./dashboard-toolbar.variants";
  import type { DashboardFacet } from "./core/dashboard";

  export interface Props {
    /** Dashboard heading displayed on the leading side of the command bar. */
    title: string;
    /** Semantic heading level for `title` (`1`–`6`). Defaults to `1`; set `2` when nested under another page heading. */
    level?: SectionHeadingLevel;
    /** Optional short cluster/environment badge next to the title. */
    subtitle?: string;
    /** Displays a live streaming status indicator and pause/resume toggle. */
    live?: boolean;
    /** Whether the real-time telemetry clock is currently paused. */
    paused?: boolean;
    /** Called when the operator pauses or resumes the live stream. */
    onpausedchange?: (paused: boolean) => void;
    /** Previous callback, used only when onpausedchange is absent. @deprecated Use `onpausedchange` instead. */
    ontogglepause?: () => void;
    /** Active telemetry refresh interval in milliseconds. */
    refreshMs?: number;
    /** Selectable refresh intervals in milliseconds. */
    refreshOptions?: readonly number[];
    /** Called when the operator changes the refresh cadence. */
    onrefreshchange?: (ms: number) => void;
    /** Faceted filter groups rendered as compact toggleable pills. */
    facets?: readonly DashboardFacet[];
    /** Active facet selections keyed by `facet.id -> option.id`. */
    activeFacets?: Readonly<Record<string, string>>;
    /** Called when a facet option is toggled (`null` clears that facet). */
    onfacetchange?: (facetId: string, optionId: string | null) => void;
    /** Called when the operator clicks `Clear filters`. */
    onclear?: () => void;
    /** Previous callback, used only when onclear is absent. @deprecated Use `onclear` instead. */
    onclearfilters?: () => void;
    /** Whether fullscreen / TV wallboard mode is currently active. */
    fullscreen?: boolean;
    /** Called when the operator toggles fullscreen / TV wallboard mode. */
    onfullscreenchange?: (fullscreen: boolean) => void;
    /** Previous callback, used only when onfullscreenchange is absent. @deprecated Use `onfullscreenchange` instead. */
    ontogglefullscreen?: () => void;
    /**
     * The pills' and actions' size, `xs` to `lg`, relative to Density: their height, the strip's
     * type and inset. Slotted actions inherit it as their control size. Defaults to `sm`.
     */
    size?: DashboardToolbarSize;
    /** Extra classes merged onto the toolbar root. */
    class?: string;
    /** Optional trailing custom actions (e.g. density switcher, export menu). */
    actions?: Snippet;
  }

  let {
    title,
    level = 1,
    subtitle,
    live = false,
    paused = false,
    onpausedchange,
    ontogglepause,
    refreshMs = 1000,
    refreshOptions = [500, 1000, 2000, 5000],
    onrefreshchange,
    facets = [],
    activeFacets = {},
    onfacetchange,
    onclear,
    onclearfilters,
    fullscreen = false,
    onfullscreenchange,
    ontogglefullscreen,
    size = "sm",
    class: className = "",
    actions,
  }: Props = $props();

  // Caller-supplied toolbar controls inherit the toolbar's size (`sm` by default).
  setContext(CONTROL_SIZE_CONTEXT, untrack(() => size));
  const styles = $derived(dashboardToolbar({ size }));
  const activeFilterCount = $derived(Object.values(activeFacets).filter(Boolean).length);

  function formatRefresh(ms: number): string {
    return ms < 1000 ? `${ms}ms` : `${ms / 1000}s`;
  }
</script>

<header
  data-dashboard-toolbar
  data-live={live ? "" : undefined}
  data-paused={paused ? "" : undefined}
  data-size={size}
  class={styles.root({ class: className })}
>
  <!-- Leading identity + Live/Pause pill -->
  <div class={styles.identity()}>
    <div class="flex min-w-0 items-baseline gap-[var(--reddb-spatial-gap-sm)]">
      <Heading {level} role="heading" class="m-0 truncate text-label font-bold text-foreground">{title}</Heading>
      {#if subtitle}
        <span class="truncate font-code text-caption text-ink-muted">{subtitle}</span>
      {/if}
    </div>

    {#if live}
      <button
        type="button"
        data-dashboard-live-toggle
        aria-pressed={paused}
        onclick={() => onpausedchange ? onpausedchange(!paused) : ontogglepause?.()}
        class={quietControl({
          ink: "foreground",
          class: `${styles.live()} border ${
            paused
              ? "border-feedback-warning-border bg-feedback-warning-surface text-feedback-warning-foreground"
              : "border-feedback-success-border bg-feedback-success-surface text-feedback-success-foreground"
          }`,
        })}
      >
        <span
          aria-hidden="true"
          class={`inline-block size-1.5 rounded-full ${
            paused ? "bg-feedback-warning-fill" : "bg-feedback-success-fill motion-safe:animate-pulse reddb-motion-loop"
          }`}
        ></span>
        {paused ? "Paused" : "Live"}
      </button>
    {/if}
  </div>

  <!-- Center faceted quick-filter pills -->
  {#if facets.length > 0}
    <div class={styles.facets()}>
      {#each facets as facet (facet.id)}
        {@const current = activeFacets[facet.id] ?? null}
        <div
          role="group"
          aria-label={facet.label}
          class={styles.group({ class: "gap-[var(--reddb-spatial-gap-sm)]" })}
        >
          <span class="px-[var(--reddb-spatial-inset-sm)] font-code text-caption text-ink-muted">{facet.label}</span>
          {#each facet.options as opt (opt.id)}
            {@const active = current === opt.id}
            <button
              type="button"
              data-facet={facet.id}
              data-facet-option={opt.id}
              aria-pressed={active}
              onclick={() => onfacetchange?.(facet.id, active ? null : opt.id)}
              class={quietControl({
                ink: active ? "foreground" : "muted",
                class: `${styles.action()} ${
                  active ? "bg-elevation-raised-surface font-medium" : ""
                }`,
              })}
            >
              {opt.label}{#if opt.count !== undefined} <span class="text-ink-muted">{opt.count}</span>{/if}
            </button>
          {/each}
        </div>
      {/each}

      {#if activeFilterCount > 0}
        <button
          type="button"
          data-dashboard-clear-filters
          onclick={() => (onclear ?? onclearfilters)?.()}
          class={quietControl({
            ink: "foreground",
            class: styles.action({ class: "border border-muted bg-elevation-sunken-surface" }),
          })}
        >
          Clear ({activeFilterCount})
        </button>
      {/if}
    </div>
  {/if}

  <!-- Trailing refresh rate, custom actions, and Fullscreen TV toggle -->
  <div class={styles.actions()}>
    {#if live && onrefreshchange && refreshOptions.length > 0}
      <div
        role="group"
        aria-label="Refresh interval"
        class={styles.group()}
      >
        {#each refreshOptions as ms (ms)}
          {@const active = refreshMs === ms}
          <button
            type="button"
            aria-pressed={active}
            onclick={() => onrefreshchange?.(ms)}
            class={quietControl({
              ink: active ? "foreground" : "muted",
              class: `${styles.action()} ${
                active ? "bg-elevation-raised-surface font-medium" : ""
              }`,
            })}
          >
            {formatRefresh(ms)}
          </button>
        {/each}
      </div>
    {/if}

    {#if actions}
      {@render actions()}
    {/if}

    {#if onfullscreenchange || ontogglefullscreen}
      <button
        type="button"
        data-dashboard-fullscreen-toggle
        aria-pressed={fullscreen}
        onclick={() => onfullscreenchange ? onfullscreenchange(!fullscreen) : ontogglefullscreen?.()}
        class={quietControl({
          ink: fullscreen ? "foreground" : "muted",
          class: `${styles.action()} border border-muted font-medium ${
            fullscreen ? "bg-elevation-raised-surface" : "bg-elevation-sunken-surface"
          }`,
        })}
      >
        {fullscreen ? "Exit TV" : "TV (F)"}
      </button>
    {/if}
  </div>
</header>
