<!--
  HeroCta is an explicitly named Marketing specialization. It owns no button
  implementation: the canonical Base Button still owns the element, native
  anchor attributes, disabled/loading semantics, variants, and appearance.

  A hero's arrangement, copy, imagery, and set of actions stay with the page.
  This component is only the stable directional control used inside one.
-->
<script lang="ts">
 import type {HeroCtaContract} from "../core/contracts/herocta";
  import { Button, type ButtonVariant } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAnchorAttributes } from "svelte/elements";
  import { heroCta, HERO_CTA_BUTTON_SIZE } from "./hero-cta.variants";

  interface Props extends Omit<Omit<HTMLAnchorAttributes, "class" | "href">, keyof HeroCtaContract>, HeroCtaContract {
    /** Extra classes merged by Base Button. */
    class?: string;
    /**
     * The action's label, rendered inside the Base Button and used as the link's accessible name.
     */
    children?: Snippet;
  }

  const {
    href,
    variant = "primary",
    loading = false,
    disabled = false,
    block = false,
    size = "md",
    class: className,
    children,
    ...rest
  }: Props = $props();
</script>

<Button
  {...rest}
  {href}
  {variant}
  size={HERO_CTA_BUTTON_SIZE[size]}
  {loading}
  {disabled}
  {block}
  class={heroCta({ size, class: className })}
  data-hero-cta
  data-size={size}
>
  {@render children?.()}
</Button>
