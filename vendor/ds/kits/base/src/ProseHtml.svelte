<!--
  Prose for a document that arrives as an HTML string: a Markdown renderer's
  output. It highlights the fenced code, so it carries the highlighter; Prose,
  which takes elements, does not.
-->
<script lang="ts">
  import type { HTMLAttributes } from "svelte/elements";
  import Prose from "./Prose.svelte";
  import { checkCodeColors } from "./core/development";
  import { highlightCodeHtml } from "./core/highlight-html";
  import type { ProseElement, ProseMeasure } from "./prose.variants";

  interface Props extends Omit<HTMLAttributes<HTMLElement>, "class" | "children"> {
    /**
     * The rendered document. Its fenced code (`<pre><code class="language-sql">`) is highlighted during
     * render, on the server too. It is not sanitised: pass HTML that is safe to render.
     */
    html: string;
    /** The reading width: `prose` (the Theme's measure, the default), `content` or `full`. */
    measure?: ProseMeasure;
    /** Tint every other body row of the document's tables, for long tables read across. */
    striped?: boolean;
    /** The element rendered: `div` (default), `article` or `section`. */
    as?: ProseElement;
    /** Extra classes merged onto the document root, such as the caller's own inset. */
    class?: string;
  }

  const { html, measure = "prose", striped = false, as = "div", class: className, ...rest }: Props = $props();

  const highlighted = $derived(highlightCodeHtml(html, "ProseHtml"));
</script>

<Prose
  {...rest}
  {measure}
  {striped}
  {as}
  class={className}
  {@attach (element: HTMLElement) => {
    highlighted;
    checkCodeColors("ProseHtml", element.querySelector("pre code"));
  }}>{@html highlighted}</Prose>
