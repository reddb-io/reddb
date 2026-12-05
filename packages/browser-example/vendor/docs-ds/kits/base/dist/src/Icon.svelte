<!-- The only sanctioned seam between a Kit component and a lucide glyph. -->
<script lang="ts" module>
  import type { LucideProps } from "@lucide/svelte";
  import type { Component } from "svelte";

  /*! @license Built-in icon geometry: Copyright (c) 2026 Lucide Icons and Contributors.
   * Permission to use, copy, modify, and/or distribute this software for any
   * purpose with or without fee is hereby granted, provided that the above
   * copyright notice and this permission notice appear in all copies.
   * THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
   * WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
   * MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
   * ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
   * WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
   * ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
   * OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
   */

  export { ICON_SIZES, ICON_COLORS, type IconSize, type IconColor } from "./core/icon";
  import { iconColor, iconDimension, type IconColor, type IconSize } from "./core/icon";

  export type IconGlyphProps = LucideProps;
  export type IconGlyph = Component<IconGlyphProps>;
</script>

<script lang="ts">
  import type { SVGAttributes } from "svelte/elements";

  interface Props
    extends Omit<
      SVGAttributes<SVGSVGElement>,
      "color" | "height" | "stroke" | "stroke-width" | "width"
    > {
    /** A consumer-supplied Lucide glyph, or a built-in glyph without loading the optional icon package. */
    icon: IconGlyph | "menu" | "chevron-down" | "x" | "maximize" | "restore" | "mic" | "eye";
    /** Density-responsive DS size for a glyph alone in a control, or `text` to follow the label it sits beside (ADR 0054). */
    size?: IconSize;
    /**
     * Semantic Theme color; raw color values are deliberately not accepted.
     * `current` inherits the surrounding ink, so a glyph follows its control's
     * hover and selected states or a caller's token-backed text class. It is
     * the default (ADR 0054); `foreground` keeps full ink inside muted text.
     */
    color?: IconColor;
  }

  let {
    icon: Glyph,
    size = "md",
    color = "current",
    class: className,
    ...rest
  }: Props = $props();

  const dimension = $derived(iconDimension(size));
  const resolvedColor = $derived(iconColor(color));
  // Keep the public seam exact (`IconGlyph` is Lucide's own props) while
  // preventing Svelte's template checker from expanding the complete SVG
  // attribute union at this dynamic component boundary.
  const RenderGlyph = $derived(Glyph as Component<Record<string, unknown>>);
</script>

{#if typeof Glyph === "string"}
  <!-- Geometry: Lucide menu, chevron-down, x, maximize-2 and minimize-2, @lucide/svelte 1.52.0 (ISC). -->
  <svg {...rest} data-icon width={dimension} height={dimension} viewBox="0 0 24 24" fill="none" stroke={resolvedColor} stroke-width="2" stroke-linecap="round" stroke-linejoin="round" class={className}>
    {#if Glyph === "eye"}<path d="M2.062 12.348a1 1 0 0 1 0-.696 10.75 10.75 0 0 1 19.876 0 1 1 0 0 1 0 .696 10.75 10.75 0 0 1-19.876 0" /><circle cx="12" cy="12" r="3" />{:else if Glyph === "mic"}<rect x="9" y="2" width="6" height="12" rx="3" /><path d="M5 10a7 7 0 0 0 14 0M12 17v5M8 22h8" />{:else if Glyph === "chevron-down"}<path d="m6 9 6 6 6-6" />{:else if Glyph === "maximize"}<path d="M15 3h6v6" /><path d="m21 3-7 7" /><path d="m3 21 7-7" /><path d="M9 21H3v-6" />{:else if Glyph === "restore"}<path d="M14 10 21 3" /><path d="M20 10h-6V4" /><path d="m3 21 7-7" /><path d="M4 14h6v6" />{:else if Glyph === "x"}<path d="M18 6 6 18" /><path d="m6 6 12 12" />{:else}<path d="M4 5h16" /><path d="M4 12h16" /><path d="M4 19h16" />{/if}
  </svg>
{:else}
  <RenderGlyph {...rest} data-icon size={dimension} color={resolvedColor} strokeWidth={2} class={className} />
{/if}
