<!-- The uppercase micro-label above a heading, in the Theme's eyebrow role (ADR 0025). -->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { eyebrow, type EyebrowElement } from "./eyebrow.variants";

  interface Props extends Omit<HTMLAttributes<HTMLElement>, "class"> {
    /** The element rendered: `p` (default), `span` or `div` — never a heading. */
    as?: EyebrowElement;
    /** Extra classes merged onto the rendered element. */
    class?: string;
    /** The micro-label text, usually a short phrase naming the section that follows. */
    children: Snippet;
  }

  const { as = "p", class: className, children, ...rest }: Props = $props();
</script>

<!-- Static branches rather than `<svelte:element>` avoid hydration detach on above-the-fold eyebrows. -->
{#if as === "span"}<span {...rest} data-eyebrow data-type-role="eyebrow" class={eyebrow({ class: className })}>{@render children()}</span>
{:else if as === "div"}<div {...rest} data-eyebrow data-type-role="eyebrow" class={eyebrow({ class: className })}>{@render children()}</div>
{:else}<p {...rest} data-eyebrow data-type-role="eyebrow" class={eyebrow({ class: className })}>{@render children()}</p>{/if}
