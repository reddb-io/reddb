<script module lang="ts">
export * from "../core/models/statband";
</script>

<script lang="ts">
import type {StatBandItem,StatBandColumns,StatBandLayout} from "../core/models/statband";
 import type {StatBandContract} from "../core/contracts/statband";
  import { Container } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import { statBand } from "./stat-band.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class">, keyof StatBandContract>, StatBandContract {
    /** Extra classes merged over the root `section`'s own. */
    class?: string;
  }

  const {
    stats,
    label,
    layout = "band",
    columns = 3,
    contained = true,
    size = "md",
    class: className,
    ...rest
  }: Props = $props();
  const styles = $derived(statBand({ layout, columns, size }));
</script>

{#snippet list()}
  <dl data-stat-band-list class={styles.list()}>
    {#each stats as stat (stat.id)}
      <div data-stat-band-item data-stat-id={stat.id} class={styles.item()}>
        <dt data-stat-band-metric class={styles.metric()}>{stat.metric}</dt>
        <dd data-stat-band-claim class={styles.claim()}>{stat.claim}</dd>
      </div>
    {/each}
  </dl>
{/snippet}

<section
  {...(rest as Record<string, unknown>)}
  data-stat-band
  data-size={size}
  aria-label={label}
  class={styles.root({ class: className })}
>
  {#if contained}<Container>{@render list()}</Container>{:else}{@render list()}{/if}
</section>
