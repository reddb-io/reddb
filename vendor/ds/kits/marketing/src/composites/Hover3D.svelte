<!-- Pointer decoration around a canonical Card; the card's content stays natively usable. -->
<script lang="ts">
 import type {Hover3DContract} from "../core/contracts/hover3d";
  import {
    Card,
    type CardPadding,
    type CardVariant,
  } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "children" | "class" | "onpointerleave" | "onpointermove" | "style">, keyof Hover3DContract>, Hover3DContract {
    /** Content placed inside the tilting Card. */
    children: Snippet;
    /**
     * Extra classes merged onto the wrapper element that holds the perspective and listens to the
     * pointer.
     */
    class?: string;
  }

  const {
    children,
    maxTilt = 8,
    perspective = "56rem",
    variant = "outline",
    padding = "md",
    class: className,
    cardClass,
    style,
    ...rest
  }: Props = $props();

  function tilt(event: PointerEvent): void {
    const root = event.currentTarget;
    if (!(root instanceof HTMLElement)) return;
    const bounds = root.getBoundingClientRect();
    if (bounds.width === 0 || bounds.height === 0) return;
    const horizontal = (event.clientX - bounds.left) / bounds.width - 0.5;
    const vertical = (event.clientY - bounds.top) / bounds.height - 0.5;
    root.style.setProperty("--hover-3d-rotate-x", `${-vertical * maxTilt * 2}deg`);
    root.style.setProperty("--hover-3d-rotate-y", `${horizontal * maxTilt * 2}deg`);
  }

  function settle(event: PointerEvent): void {
    const root = event.currentTarget;
    if (!(root instanceof HTMLElement)) return;
    root.style.setProperty("--hover-3d-rotate-x", "0deg");
    root.style.setProperty("--hover-3d-rotate-y", "0deg");
  }
</script>

<div
  {...rest}
  data-hover-3d
  class={`w-full [perspective:var(--hover-3d-perspective)] ${className ?? ""}`}
  style={`--hover-3d-perspective: ${perspective}; --hover-3d-rotate-x: 0deg; --hover-3d-rotate-y: 0deg; ${style ?? ""}`}
  onpointermove={tilt}
  onpointerleave={settle}
>
  <Card
    {variant}
    {padding}
    class={`[transform:rotateX(var(--hover-3d-rotate-x))_rotateY(var(--hover-3d-rotate-y))] motion-safe:transition-transform motion-safe:duration-150 motion-reduce:transform-none motion-reduce:transition-none ${cardClass ?? ""}`}
  >
    {@render children()}
  </Card>
</div>
