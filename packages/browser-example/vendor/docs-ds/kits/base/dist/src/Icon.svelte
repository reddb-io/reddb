<!-- The only sanctioned seam between a Kit component and a lucide glyph. -->
<script lang="ts" module>
  import type { LucideProps } from "@lucide/svelte";
  import type { Component } from "svelte";

  export { ICON_SIZES, ICON_COLORS, type IconSize, type IconColor } from "./core/icon";
  import { iconColor, iconDimension, type BuiltinIconName, type IconColor, type IconSize } from "./core/icon";

  export type IconGlyphProps = LucideProps;
  export type IconGlyph = Component<IconGlyphProps>;
</script>

<script lang="ts">
  import BuiltinIcon from "./internal/BuiltinIcon.svelte";
  import type { SVGAttributes } from "svelte/elements";

  interface Props
    extends Omit<
      SVGAttributes<SVGSVGElement>,
      "color" | "height" | "stroke" | "stroke-width" | "width"
    > {
    /** A consumer-supplied Lucide glyph, or a built-in glyph without loading the optional icon package. */
    icon: IconGlyph | BuiltinIconName;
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
  <BuiltinIcon {...rest} icon={Glyph} {size} {color} class={className} />
{:else}
  <RenderGlyph {...rest} data-icon size={dimension} color={resolvedColor} strokeWidth={2} class={className} />
{/if}
