<script module lang="ts">
  export type { StripMetric } from "./core/contracts/metricstrip";
</script>

<script lang="ts">
  import KpiCard from "./KpiCard.svelte";
  import Sparkline from "./Sparkline.svelte";
  import { uniqueEntities } from "./operational";
  import { metricStrip } from "./metric-strip.variants";
  import type { MetricStripContract } from "./core/contracts/metricstrip";
  interface Props extends MetricStripContract {
    /** Additional root classes. */
    class?: string;
  }
  let { label, items, size = "md", class: className }: Props = $props();
</script>

<div
  data-metric-strip
  role="group"
  aria-label={label}
  data-size={size}
  class={metricStrip({ size, class: className })}
>
  {#each uniqueEntities(items, "MetricStrip") as metric (metric.id)}{#if metric.values?.length}<KpiCard
        action={metric.action}
        {size}
        label={metric.label}
        value={metric.value}
        description={metric.description}
        delta={metric.delta}
        polarity={metric.polarity}
        >{#snippet sparkline()}<Sparkline
            values={metric.values ?? []}
            variant={metric.variant ?? "line"}
            label={`${metric.label} trend`}
          />{/snippet}</KpiCard
      >{:else}<KpiCard
        action={metric.action}
        {size}
        label={metric.label}
        value={metric.value}
        description={metric.description}
        delta={metric.delta}
        polarity={metric.polarity}
      />{/if}{/each}
</div>
