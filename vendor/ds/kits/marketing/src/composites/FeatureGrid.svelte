<script module lang="ts">
  import type { Snippet } from "svelte";

  /** One product claim in canonical reading order. */
  export interface FeatureGridItem {
    id: string;
    title: string;
    description: string;
    /** Caller-owned visual with its own accessible alternative. */
    icon?: Snippet;
    /** Compact alphanumeric identifier, such as a driver or runtime abbreviation. */
    badge?: string;
  }

  export type FeatureGridVariant = "cards" | "compact";
</script>

<script lang="ts">
 import type {FeatureGridContract} from "../core/contracts/featuregrid";
  import {
    Card,
    GridList,
    type GridListColumn,
    type SectionHeadingLevel,
  } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import { featureGrid } from "./feature-grid.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLUListElement>, "children" | "class">, keyof FeatureGridContract>, FeatureGridContract {
    /** Feature claims in canonical reading order, one card each. */
    items: readonly FeatureGridItem[];
    /**
     * Arrangement: `cards` (default) for roomy cards, or `compact` for dense, square-cornered rows
     * with tighter gaps.
     */
    variant?: FeatureGridVariant;
    /** Extra classes, merged over the grid list's own. */
    class?: string;
  }

  const {
    items,
    label,
    level = 3,
    variant = "cards",
    columns = 3,
    size = "md",
    class: className,
    ...rest
  }: Props = $props();
  const styles = $derived(featureGrid({ variant, size }));
</script>

<GridList
  {...(rest as Record<string, unknown>)}
  data-feature-grid
  data-size={size}
  aria-label={label}
  {columns}
  class={styles.root({ class: className })}
>
  {#each items as item (item.id)}
    <li data-feature-grid-item data-feature-id={item.id} class={styles.item()}>
      <Card class={styles.card()} padding="none">
        <div class={styles.content()}>
          {#if item.badge}<span data-feature-grid-badge class={styles.badge()}>{item.badge}</span>{/if}
          <div class={styles.body()}>
            {#if item.icon}
              <div data-feature-grid-icon class={styles.icon()}>{@render item.icon()}</div>
            {/if}
            {#if level === 1}<h1 class={styles.title()}>{item.title}</h1>
            {:else if level === 2}<h2 class={styles.title()}>{item.title}</h2>
            {:else if level === 3}<h3 class={styles.title()}>{item.title}</h3>
            {:else if level === 4}<h4 class={styles.title()}>{item.title}</h4>
            {:else if level === 5}<h5 class={styles.title()}>{item.title}</h5>
            {:else}<h6 class={styles.title()}>{item.title}</h6>{/if}
            <p data-feature-grid-description class={styles.description()}>{item.description}</p>
          </div>
        </div>
      </Card>
    </li>
  {/each}
</GridList>
