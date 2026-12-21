<!-- A caller-authored plan comparison composed through the canonical Base Table. -->
<script module lang="ts">
export * from "../core/models/pricing";
</script>

<script lang="ts">
import type {PricingFeature,PricingPlan,PricingStructuredData} from "../core/models/pricing";
 import type {PricingContract} from "../core/contracts/pricing";
  import {
    Button,
    Table,
    type TableCellContext,
    type TableColumn,
    type TableRow,
  } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import JsonLd from "../primitives/JsonLd.svelte";
  import { offersFromPlans, product } from "../structured-data";
  import { pricing } from "./conversion.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "children" | "class">, keyof PricingContract>, PricingContract {
    /**
     * Extra classes merged over the root element's own, which wraps the scroll hint and the table.
     */
    class?: string;
  }

  const {
    caption,
    plans,
    features,
    priceLabel = "Price",
    actionLabel = "Choose a plan",
    detailsLabel = "Plan details",
    structuredData,
    class: className,
    ...rest
  }: Props = $props();
  const styles = pricing();
  const structured = $derived(
    structuredData
      ? product({
          name: structuredData.name,
          description: structuredData.description,
          url: structuredData.url,
          brand: structuredData.brand,
          offers: offersFromPlans(plans, {
            currency: structuredData.currency,
            origin: structuredData.origin,
            billingPeriod: structuredData.billingPeriod,
          }),
        })
      : undefined,
  );
  const columns = $derived<readonly TableColumn[]>([
    { key: "__feature", header: detailsLabel },
    ...plans.map((plan) => ({ key: plan.id, header: plan.name })),
  ]);
  const rows = $derived<readonly TableRow[]>([
    {
      __feature: priceLabel,
      __kind: "price",
      ...Object.fromEntries(plans.map((plan) => [plan.id, plan.price])),
    },
    ...features.map((feature) => ({
      __feature: feature.label,
      __kind: "feature",
      ...Object.fromEntries(plans.map((plan) => [plan.id, plan.values[feature.key] ?? ""])),
    })),
    {
      __feature: actionLabel,
      __kind: "action",
      ...Object.fromEntries(plans.map((plan) => [plan.id, plan.action.label])),
    },
  ]);

  function planFor(columnKey: string): PricingPlan | undefined {
    return plans.find((plan) => plan.id === columnKey);
  }
</script>

{#snippet pricingCell(context: TableCellContext)}
  {#if context.row.__kind === "action" && context.column.key !== "__feature"}
    {@const plan = planFor(context.column.key)}
    {#if plan}
      <Button
        href={plan.action.href}
        variant={plan.featured ? "primary" : "secondary"}
        data-track={plan.action["data-track"]}
        data-track-location={plan.action["data-track-location"]}
        data-track-label={plan.action["data-track-label"]}
      >{plan.action.label}</Button>
    {/if}
  {:else}
    {context.value}
  {/if}
{/snippet}

<div
  {...(rest as Record<string, unknown>)}
  data-pricing
  class={styles.root({ class: className })}
>
  <p
    class={styles.hint()}
    data-pricing-scroll-hint
  >
    Swipe horizontally to compare every plan.
  </p>
  <Table
    {caption}
    {columns}
    {rows}
    rowHeader="__feature"
    cell={pricingCell}
    containerClass={styles.scroller()}
    headClass={styles.snap()}
    cellClass={styles.snap()}
    data-pricing-table
  />
  {#if structured}<JsonLd data={structured} placement="inline" />{/if}
</div>
