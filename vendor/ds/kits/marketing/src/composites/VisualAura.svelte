<!-- A presentation-only glow anchored by the canonical Base Indicator contract. -->
<script lang="ts">
 import type {VisualAuraContract} from "../core/contracts/visualaura";
  import { Indicator } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { visualAura } from "./decorative-motion.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLSpanElement>, "children" | "class">, keyof VisualAuraContract>, VisualAuraContract {
    /** The content the glow sits behind; it renders above the glow. */
    children: Snippet;
    /** Extra classes merged over the Indicator root's own. */
    class?: string;
  }

  const {
    children,
    glow,
    class: className,
    ...rest
  }: Props = $props();

  const resolvedGlow = $derived(glow ?? "primary");
  const styles = $derived(visualAura({ glow: resolvedGlow }));
</script>

{#snippet glowMarker()}
  <span
    data-visual-aura-glow
    data-visual-aura-glow-role={resolvedGlow}
    aria-hidden="true"
    class={styles.glow()}
  ></span>
{/snippet}

{#snippet content()}
  <span data-visual-aura-content class={styles.content()}>{@render children()}</span>
{/snippet}

<Indicator
  {...rest}
  data-visual-aura
  marker={glowMarker}
  children={content}
  position="middle-start"
  class={styles.root({ class: className })}
/>
