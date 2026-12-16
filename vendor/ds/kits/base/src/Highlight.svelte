<script lang="ts">
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { highlight } from "./editorial.variants";
  import { type HighlightContract, highlightTone } from "./core/contracts/editorial";

  interface Props extends HighlightContract, Omit<HTMLAttributes<HTMLElement>, "class" | "title" | "children"> {
    /** Inline text to emphasize. */
    children: Snippet;
    /** Additional classes for the root. */
    class?: string;
  }

  let { variant = "underline", tone, class: extra, children, ...rest }: Props = $props();
  const classes = $derived(highlight({ variant, tone: tone ?? highlightTone(variant), class: extra }));
</script>

{#if variant === "mark"}
  <mark {...rest} data-highlight={variant} class={classes}>{@render children()}</mark>
{:else}
  <strong {...rest} data-highlight={variant} class={classes}>{@render children()}</strong>
{/if}
