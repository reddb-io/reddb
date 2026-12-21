<!-- A background image with DS-owned art direction and legibility treatment. -->
<script lang="ts">
 import type {BackgroundImageContract} from "../core/contracts/backgroundimage";
  import type { Snippet } from "svelte";
  import type { HTMLImgAttributes } from "svelte/elements";

  export type BackgroundImageFit = "cover" | "contain";
  export type BackgroundImageScrim = "none" | "subtle" | "strong";

  interface Props extends Omit<Omit<HTMLImgAttributes, "class" | "style">, keyof BackgroundImageContract>, BackgroundImageContract {
    /** Extra classes merged over the background region's root element. */
    class?: string;
    /** Foreground content layered above the image and kept in document flow. */
    children?: Snippet;
  }

  const {
    fit = "cover",
    focal = "center",
    scrim = "subtle",
    ratio = 16 / 9,
    minHeight,
    sources = [],
    priority = false,
    class: className,
    imageClass,
    children,
    ...rest
  }: Props = $props();

  const alt = $derived(rest.alt ?? "");
  const decorative = $derived(alt === "");
  const scrimClass = $derived(
    scrim === "strong" ? "bg-background/80" : "bg-background/50",
  );
</script>

{#snippet img()}
  <img
    {...rest}
    {alt}
    aria-hidden={rest["aria-hidden"] ?? (decorative ? "true" : undefined)}
    loading={rest.loading ?? (priority ? "eager" : "lazy")}
    decoding={rest.decoding ?? (priority ? "sync" : "async")}
    fetchpriority={rest.fetchpriority ?? (priority ? "high" : undefined)}
    style:aspect-ratio={String(ratio)}
    class={`absolute inset-0 size-full ${imageClass ?? ""}`}
    style:object-fit={fit}
    style:object-position={focal}
  />
{/snippet}

<div
  data-background-image
  style:min-height={minHeight}
  class={`relative isolate grid w-full overflow-hidden ${className ?? ""}`}
>
  <span
    data-background-media-ratio
    aria-hidden="true"
    style:aspect-ratio={String(ratio)}
    class="pointer-events-none invisible col-start-1 row-start-1 w-full min-w-0"
  ></span>
  <!-- The ratio box above reserves the space; the img restates the ratio so a
       reader of the element alone (and the Kit's sizing contract) sees it. -->
  {#if sources.length > 0}
    <picture data-background-image-picture class="contents">
      {#each sources as source (source.srcset)}
        <source srcset={source.srcset} type={source.type} media={source.media} sizes={source.sizes ?? rest.sizes} />
      {/each}
      {@render img()}
    </picture>
  {:else}
    {@render img()}
  {/if}
  {#if scrim !== "none"}
    <span
      data-background-media-scrim={scrim}
      aria-hidden="true"
      class={`pointer-events-none absolute inset-0 ${scrimClass}`}
    ></span>
  {/if}
  {#if children}
    <div
      data-background-media-content
      class="relative z-[1] col-start-1 row-start-1 min-h-0"
    >
      {@render children()}
    </div>
  {/if}
</div>
