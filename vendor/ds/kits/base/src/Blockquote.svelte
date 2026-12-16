<script lang="ts">
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { blockquote } from "./editorial.variants";
  import { type BlockquoteContract } from "./core/contracts/editorial";

  interface Props extends BlockquoteContract, Omit<HTMLAttributes<HTMLElement>, "class" | "title" | "children"> {
    /** Quoted material, with optional paragraphs. */
    children: Snippet;
    /** Additional classes for the root. */
    class?: string;
  }

  let { tone = "neutral", attribution, cite, class: extra, children, ...rest }: Props = $props();
  const s = $derived(blockquote({ tone }));
</script>

<figure {...rest} data-blockquote class={s.root({ class: extra })}>
  <blockquote {cite} class={s.quote()}>{@render children()}</blockquote>
  {#if attribution}<figcaption class={s.credit()}>{attribution}</figcaption>{/if}
</figure>
