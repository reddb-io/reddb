<!-- One signed depth plane inside a ParallaxScene. -->
<script lang="ts">
 import type {ParallaxLayerContract} from "../core/contracts/parallaxlayer";
  import { useReducedMotion } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { DEFAULT_PARALLAX_SPEED, parallax } from "../parallax";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "children" | "class">, keyof ParallaxLayerContract>, ParallaxLayerContract {
    /** Extra classes merged onto the layer. */
    class?: string;
    /** Content carried on this depth plane; it moves with the layer's `speed`. */
    children?: Snippet;
  }

  const {
    speed = DEFAULT_PARALLAX_SPEED,
    debug = false,
    class: className,
    children,
    ...rest
  }: Props = $props();
  const reducedMotion = useReducedMotion();
</script>

<div
  use:parallax={{ speed, debug }}
  {...rest}
  data-parallax-layer
  data-parallax-motion={reducedMotion.current ? "disabled" : "depth"}
  class={`will-change-transform motion-reduce:transform-none ${debug ? "ring-1 ring-current" : ""} ${className ?? ""}`}
>
  {@render children?.()}
</div>
