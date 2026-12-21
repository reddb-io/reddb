<!-- A bounded stage whose layers share one native timeline or passive fallback listener. -->
<script lang="ts">
 import type {ParallaxSceneContract} from "../core/contracts/parallaxscene";
  import { useReducedMotion } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "children" | "class">, keyof ParallaxSceneContract>, ParallaxSceneContract {
    /** Extra classes merged onto the scene. */
    class?: string;
    /** The scene's `ParallaxLayer` planes and any static content. */
    children?: Snippet;
  }

  const {
    debug = false,
    class: className,
    children,
    ...rest
  }: Props = $props();
  const reducedMotion = useReducedMotion();
</script>

<div
  {...rest}
  data-parallax-scene
  data-parallax-debug={debug ? "" : undefined}
  data-parallax-motion={reducedMotion.current ? "disabled" : "depth"}
  class={`relative overflow-hidden ${debug ? "ring-1 ring-current [&_[data-parallax-layer]]:ring-1 [&_[data-parallax-layer]]:ring-current" : ""} ${className ?? ""}`}
>
  {@render children?.()}
</div>
