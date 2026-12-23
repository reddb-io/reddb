<!--
  Rendered long-form HTML — CommonMark and GFM — on the Theme's type roles.
  It styles its children from the outside, so a Markdown
  renderer's output (or `{@html}` the caller has sanitised) reads as a document.
  `ProseHtml` takes that output as a string and highlights its code.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { checkStyles } from "./core/development";
  import { prose, type ProseElement, type ProseMeasure } from "./prose.variants";

  interface Props extends Omit<HTMLAttributes<HTMLElement>, "class"> {
    /** The reading width, on DS-named widths: `prose` (the Theme's measure: 65ch of the body size, 68ch under Article; the default), `content` or `full`. */
    measure?: ProseMeasure;
    /** Tint every other body row of the document's tables, for long tables read across. */
    striped?: boolean;
    /** The element rendered: `div` (default), `article` or `section`. */
    as?: ProseElement;
    /** Extra classes merged onto the document root, such as the caller's own inset. */
    class?: string;
    /** The rendered document: unclassed CommonMark or GFM markup, or sanitised `{@html}`. */
    children?: Snippet;
  }

  const {
    measure = "prose",
    striped = false,
    as = "div",
    class: className,
    children,
    ...rest
  }: Props = $props();

  let element = $state<HTMLElement>();

  $effect(() => checkStyles("Prose", element));
</script>

<svelte:element
  this={as}
  bind:this={element}
  {...rest}
  data-prose
  data-prose-measure={measure}
  class={prose({ measure, striped, class: className })}
>{@render children?.()}</svelte:element>
