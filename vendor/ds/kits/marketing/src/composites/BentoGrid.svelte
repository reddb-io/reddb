<script module lang="ts">
  import type { Snippet } from "svelte";
  import type { BentoGridItemSize } from "./bento-grid.variants";

  export interface BentoGridItem {
    /** Stable consumer-owned identity; array order is the canonical reading order. */
    id: string;
    /** Visual span only. It never changes DOM or keyboard order. */
    size?: BentoGridItemSize;
    /** Caller-owned card content, including its own headings and interactive elements. */
    content: Snippet;
  }
</script>

<script lang="ts">
 import type {BentoGridContract} from "../core/contracts/bentogrid";
  import { Card, GridList } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import { bentoGrid, bentoGridItem } from "./bento-grid.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLUListElement>, "children" | "class">, keyof BentoGridContract>, BentoGridContract {
    /**
     * Tiles in canonical reading order; each item's `size` changes only its visual span, never DOM
     * or keyboard order.
     */
    items: readonly BentoGridItem[];
    /**
     * Extra classes, merged over the grid list's own (the `<ul>` inside the container-query frame).
     */
    class?: string;
  }

  const { items, label, size = "md", class: className, ...rest }: Props = $props();
  const styles = $derived(bentoGrid({ size }));
</script>

<div data-bento-grid-frame class={styles.frame()}>
  <GridList
    {...(rest as Record<string, unknown>)}
    data-bento-grid
    data-size={size}
    aria-label={label}
    columns={3}
    class={styles.root({ class: className })}
  >
    {#each items as item (item.id)}
      <li
        data-bento-grid-item
        data-bento-id={item.id}
        data-bento-size={item.size ?? "standard"}
        class={bentoGridItem({ size: item.size })}
      >
        <Card class={styles.card()} padding="none">
          <div data-bento-grid-content class={styles.content()}>{@render item.content()}</div>
        </Card>
      </li>
    {/each}
  </GridList>
</div>
