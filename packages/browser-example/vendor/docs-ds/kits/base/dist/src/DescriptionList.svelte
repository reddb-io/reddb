<script lang="ts">
  import type { HTMLAttributes } from "svelte/elements";
  import {
    descriptionList,
    type DescriptionListGap,
    type DescriptionListItem,
  } from "./description-list.variants";

  interface Props extends Omit<HTMLAttributes<HTMLDListElement>, "class"> {
    /**
     * The term and detail pairs, in order; each side is a string or a Snippet. Renders nothing when
     * omitted.
     */
    items?: readonly DescriptionListItem[];
    /** Density-owned space between and within items: `sm`, `md` (the default) or `lg`. */
    gap?: DescriptionListGap;
    /** Subtle hairline separators between consecutive rows. Defaults to `true`. */
    dividers?: boolean;
    /** Extra classes merged onto the `dl` root. */
    class?: string;
  }

  let { items = [], gap = "md", dividers = true, class: className, ...rest }: Props = $props();
  const slots = $derived(descriptionList({ gap, dividers }));
</script>

<dl
  {...(rest as Record<string, unknown>)}
  data-description-list
  data-dividers={dividers ? "true" : "false"}
  class={slots.root({ class: className })}
>
  {#each items as item}
    <div data-description-item class={slots.item()}>
      <dt class={slots.term()}>
        {#if typeof item.term === "string"}{item.term}{:else}{@render item.term()}{/if}
      </dt>
      <dd class={slots.detail()}>
        {#if typeof item.detail === "string"}{item.detail}{:else}{@render item.detail()}{/if}
      </dd>
    </div>
  {/each}
</dl>
