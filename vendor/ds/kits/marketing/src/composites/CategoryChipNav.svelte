<!-- A labelled, horizontally scrollable category-filter navigation. -->
<script lang="ts">
 import type {CategoryChipNavContract} from "../core/contracts/categorychipnav";
  import { Stack } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import CategoryChip, { type CategoryChipItem } from "./CategoryChip.svelte";
  import { categoryChipNav } from "./editorial.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class">, keyof CategoryChipNavContract>, CategoryChipNavContract {
    /** Extra classes, merged onto the root `<nav>`. */
    class?: string;
  }

  const { label, items, class: className, ...rest }: Props = $props();
  const styles = $derived(categoryChipNav());
</script>

<nav
  {...(rest as Record<string, unknown>)}
  data-category-chip-nav
  aria-label={label}
  class={styles.root({ class: className })}
>
  <Stack gap="sm">
    <ul data-category-chip-list class={styles.list()}>
      {#each items as item (item.id)}
        <li>
          <CategoryChip
            href={item.href}
            label={item.label}
            count={item.count}
            active={item.active}
          />
        </li>
      {/each}
    </ul>
  </Stack>
</nav>
