<!--
  Badge — a Base Primitive for a short status marker inside running text.

  Meaning is `tone` (the shared vocabulary) and emphasis is
  `variant`; neither is the whole message, so caller-owned text is required
  and always rendered. The span has no interaction of its own; a pressed or
  linked badge is the corresponding native control wearing the exported
  badge classes.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import {
    badge,
    type BadgeSeries,
    type BadgeSize,
    type BadgeVariant,
  } from "./badge.variants";
  import type { Tone } from "./tone";
  import { getQuietDefaults } from "./quiet-defaults";
  import { isQuiet, badgeDefaultVariant, badgeIsTag } from "./core/quiet-defaults";
  import { jumpOnChange } from "./core/flourish";

  interface Props extends Omit<HTMLAttributes<HTMLSpanElement>, "class"> {
    /** Status text; required so colour can never be the whole message. */
    children: Snippet;
    /** What the status means. Defaults to `neutral`. */
    tone?: Tone;
    /** How strongly the tone is drawn: `tinted` (default), `filled`, `outline`, `neutral` (the muted fill with the tone's ink) or `text` (the ink alone). Unset inside an `AppearanceRegion` at Tiny in the Application Theme, `neutral`, or `text` for the neutral tone without a `series`. */
    variant?: BadgeVariant;
    /** `3xs` to `2xl`, each the matching control height relative to Density; `2xs` (default) is the compact label. */
    size?: BadgeSize;
    /** A categorical colour, `series-1` to `series-6` or `series-highlight` (the house red, once per view), that replaces the tone's colour for a Badge naming a kind. */
    series?: BadgeSeries;
    /** Sets the label in the code family, for a token such as an HTTP method. Defaults to `false`. */
    mono?: boolean;
    /** Extra classes, merged over the canonical appearance. */
    class?: string;
  }

  const {
    tone = "neutral",
    variant: ownVariant,
    size = "2xs",
    series,
    mono = false,
    class: className,
    children,
    ...rest
  }: Props = $props();
  const quietRegion = getQuietDefaults();
  const variant = $derived(ownVariant ?? badgeDefaultVariant(isQuiet(quietRegion), tone, series));
  const tag = $derived(badgeIsTag(isQuiet(quietRegion), mono, size));
  // A count or label that changes after mount pops the box at expressive and playful.
  let element = $state<HTMLSpanElement>();
  $effect(() => (element ? jumpOnChange(element) : undefined));
</script>

<span
  bind:this={element}
  {...rest}
  class={badge({ tone, variant, size, series, mono, tag, class: className })}
  data-badge
  data-tone={tone}
  data-variant={variant}
  data-size={size}
  data-series={series}
>
  {@render children()}
</span>
