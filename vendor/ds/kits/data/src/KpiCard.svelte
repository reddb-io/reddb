<!-- DS-owned KPI composition; optional chart content is caller-supplied. -->
<script module lang="ts">
  export * from "./core/kpi-card";
</script>

<script lang="ts">
  import {
    type KpiDeltaDirection,
    type KpiPolarity,
    type KpiDeltaSentiment,
    kpiDeltaDirection,
    kpiDeltaSentiment,
    formatKpiDelta,
  } from "./core/kpi-card";
  import type { KpiCardContract } from "./core/contracts/kpicard";
  import { Button, CONTROL_SIZE_CONTEXT } from "@reddb-io/design-system/base";
  import { setContext, type Snippet } from "svelte";
  import { kpiCard } from "./kpi-card.variants";

  interface Props extends KpiCardContract {
    /** Optional chart content, normally a Sparkline imported by the caller. */
    sparkline?: Snippet;
    /** Extra classes, merged over the root slot's own, onto the card's root `section`. */
    class?: string;
  }

  let {
    label,
    value,
    delta,
    deltaSuffix = "%",
    deltaLabel = "versus previous period",
    description,
    polarity = "higher-is-better",
    tone = "neutral",
    layout = "default",
    progress = null,
    tick,
    action,
    sparkline,
    class: className = "",
  }: Props = $props();

  // Controls inside a KpiCard inherit compact `sm` chrome sizing (ADR 0054).
  setContext(CONTROL_SIZE_CONTEXT, "sm");
  const direction = $derived(
    delta == null ? undefined : kpiDeltaDirection(delta),
  );
  const sentiment = $derived(
    delta == null ? undefined : kpiDeltaSentiment(delta, polarity),
  );
  const clampedProgress = $derived(
    progress != null && Number.isFinite(progress) ? Math.max(0, Math.min(100, progress)) : null,
  );
  const styles = $derived(
    kpiCard({ tone, sentiment, layout, trend: Boolean(sparkline) }),
  );
</script>

<section
  data-kpi-card
  data-tone={tone}
  data-layout={layout}
  data-kpi-tick={tick}
  data-delta-direction={direction}
  data-delta-sentiment={sentiment}
  data-polarity={polarity}
  aria-label={label}
  class={styles.root({ class: className })}
>
  {#if layout === "compact"}
    <div class="col-span-full flex min-w-0 flex-wrap items-center justify-between gap-x-[var(--reddb-spatial-gap-sm)] gap-y-0">
      <p data-kpi-label class={styles.label()}>{label}</p>
      {#if delta != null}
        <p data-kpi-delta class={styles.delta()}>
          <span aria-hidden="true"
            >{direction === "increase" ? "↑" : direction === "decrease" ? "↓" : "→"}</span
          ><span data-kpi-change>{formatKpiDelta(delta, deltaSuffix)}</span>
          <span class="sr-only"> {deltaLabel}</span>
        </p>
      {/if}
    </div>
    <div data-kpi-reading class={styles.reading()}>
      <div class="flex min-w-0 items-baseline gap-[var(--reddb-spatial-gap-sm)]">
        <p data-kpi-value class={styles.value()}>{value}</p>
        {#if tick && tick !== "flat"}
          <span
            aria-hidden="true"
            class={`inline-block size-1.5 shrink-0 rounded-full ${
              tick === "up" ? "bg-feedback-success-fill" : "bg-feedback-warning-fill"
            }`}
          ></span>
        {/if}
      </div>
    </div>
  {:else}
    <div data-kpi-reading class={styles.reading()}>
      <p data-kpi-label class={styles.label()}>{label}</p>
      <div class="flex min-w-0 items-baseline gap-[var(--reddb-spatial-gap-sm)]">
        <p data-kpi-value class={styles.value()}>{value}</p>
        {#if tick && tick !== "flat"}
          <span
            aria-hidden="true"
            class={`inline-block size-1.5 shrink-0 rounded-full ${
              tick === "up" ? "bg-feedback-success-fill" : "bg-feedback-warning-fill"
            }`}
          ></span>
        {/if}
      </div>
    </div>
  {/if}

  {#if (layout !== "compact" && delta != null) || description}
    <div data-kpi-details class={styles.details()}>
      {#if layout !== "compact" && delta != null}
        <div data-kpi-context class={styles.context()}>
          {#if delta != null}
            <p data-kpi-delta class={styles.delta()}>
              <span aria-hidden="true"
                >{direction === "increase"
                  ? "↑"
                  : direction === "decrease"
                    ? "↓"
                    : "→"}
              </span><span data-kpi-change
                >{formatKpiDelta(delta, deltaSuffix)}</span
              >
              <span class="sr-only"> {deltaLabel}</span>
            </p>
          {/if}
          <p
            data-kpi-comparison
            aria-hidden="true"
            class={styles.description()}
          >
            {deltaLabel}
          </p>
        </div>
      {/if}

      {#if description}
        <p data-kpi-description class={[styles.description(), "col-span-full"]}>
          {description}
        </p>
      {/if}
    </div>
  {/if}

  {#if sparkline}
    <div data-kpi-sparkline class={styles.sparkline()}>
      {@render sparkline()}
    </div>
  {/if}
  {#if action}<div data-kpi-action class={styles.action()}><Button size="sm" variant="secondary" onclick={action.onselect}>{action.label}</Button></div>{/if}
  {#if clampedProgress !== null}
    <div
      data-kpi-progress
      aria-hidden="true"
      class="col-span-full h-0.5 w-full overflow-hidden rounded-full bg-elevation-sunken-surface"
    >
      <span
        class="block h-full rounded-full transition-[width] duration-[var(--reddb-motion-slide-duration)]"
        style:width={`${clampedProgress}%`}
        style:background={tone === "danger"
          ? "var(--reddb-color-feedback-danger-fill)"
          : tone === "warning"
            ? "var(--reddb-color-feedback-warning-fill)"
            : tone === "success"
              ? "var(--reddb-color-feedback-success-fill)"
              : "var(--reddb-color-series-1)"}
      ></span>
    </div>
  {/if}
</section>
