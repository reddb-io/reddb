<script lang="ts">
  import type { HTMLAttributes } from "svelte/elements";
  import { skeleton } from "./skeleton.variants";
  import type { SkeletonContract } from "./core/contracts/skeleton";
  import { fillSkeleton, skeletonDrawing, skeletonLayer } from "./core/skeleton";

  interface Props extends SkeletonContract, Omit<HTMLAttributes<HTMLDivElement>, "class" | "children"> {
    /** Extra classes, merged over the placeholder's own, for example to set its size. */
    class?: string;
  }

  const {
    shape = "text",
    label,
    rows,
    columns,
    animated = true,
    style,
    class: className,
    ...rest
  }: Props = $props();
  const drawing = $derived(skeletonDrawing(shape, rows, columns));
  const filling = $derived(rows === "fill" && drawing !== undefined);
</script>

<div
  {...(rest as Record<string, unknown>)}
  data-skeleton
  data-shape={shape}
  class={skeleton({ shape, animated, fill: filling, class: className })}
  style={`${drawing?.tracks ? `grid-template-rows:${drawing.tracks};` : ""}${style ?? ""}`}
  role={label ? "status" : undefined}
  aria-label={label}
  aria-live={label ? "polite" : undefined}
  aria-busy={label ? "true" : undefined}
  aria-hidden={label ? undefined : "true"}
>
  {#if drawing}
    <div
      aria-hidden="true"
      class={skeletonLayer(shape, rows)}
      {@attach filling ? (layer: HTMLElement) => fillSkeleton(layer.parentElement!) : undefined}
    >{@html drawing.markup}</div>
  {/if}
</div>
