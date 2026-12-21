<!-- A background video that owns muted autoplay and motion-preference policy. -->
<script lang="ts">
 import type {BackgroundVideoContract} from "../core/contracts/backgroundvideo";
  import { jsonLdScript, useReducedMotion } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLVideoAttributes } from "svelte/elements";
  import { videoObject } from "../structured-data";

  interface Props extends Omit<Omit<HTMLVideoAttributes, "autoplay" | "class" | "controls" | "muted">, keyof BackgroundVideoContract>, BackgroundVideoContract {
    /** Extra classes merged over the background region's root element. */
    class?: string;
    /** Foreground content layered above the video and kept in document flow. */
    children?: Snippet;
  }

  const {
    autoplay = false,
    ratio = 16 / 9,
    minHeight,
    structuredData,
    class: className,
    videoClass,
    children,
    ...rest
  }: Props = $props();
  const structuredScript = $derived(structuredData ? jsonLdScript(videoObject(structuredData)) : undefined);
  const reducedMotion = useReducedMotion();
  let video = $state<HTMLVideoElement>();
  let userPaused = $state(false);
  let userRequestedPlay = $state(false);
  let paused = $state(true);
  const shouldPlay = $derived(
    !reducedMotion.current && ((autoplay && !userPaused) || userRequestedPlay),
  );

  $effect(() => {
    if (!video) return;

    video.muted = true;
    if (!shouldPlay) {
      video.pause();
      syncPlaybackState();
      return;
    }

    const attempt = video.play();
    attempt?.then(syncPlaybackState, syncPlaybackState);
  });

  function syncPlaybackState(): void {
    paused = video?.paused ?? true;
  }

  function togglePlayback(): void {
    if (reducedMotion.current || !video) return;

    if (!video.paused) {
      userPaused = true;
      userRequestedPlay = false;
      video.pause();
      syncPlaybackState();
      return;
    }

    userPaused = false;
    userRequestedPlay = true;
    const attempt = video.play();
    attempt?.then(syncPlaybackState, syncPlaybackState);
  }
</script>

<div
  data-background-video
  data-background-media-autoplay={shouldPlay ? "" : undefined}
  style:min-height={minHeight}
  class={`relative isolate grid w-full grid-rows-[minmax(0,1fr)_auto] overflow-hidden ${className ?? ""}`}
>
  <span
    data-background-media-ratio
    aria-hidden="true"
    style:aspect-ratio={String(ratio)}
    class="pointer-events-none invisible col-start-1 row-span-2 row-start-1 w-full min-w-0"
  ></span>
  <video
    bind:this={video}
    {...rest}
    preload={rest.preload ?? "metadata"}
    autoplay={shouldPlay}
    muted
    playsinline
    onplay={syncPlaybackState}
    onpause={syncPlaybackState}
    onended={syncPlaybackState}
    class={`absolute inset-0 size-full object-cover ${videoClass ?? ""}`}
  ></video>
  <button
    type="button"
    data-background-video-control
    aria-pressed={!paused}
    disabled={reducedMotion.current}
    onclick={togglePlayback}
    class="relative z-[2] col-start-1 row-start-2 mb-[var(--reddb-spatial-inset-md)] me-[var(--reddb-spatial-inset-md)] justify-self-end rounded-md bg-background/80 p-[var(--reddb-spatial-inset-sm)] text-foreground hover:bg-background focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus disabled:opacity-60"
  >
    {paused ? "Play video" : "Pause video"}
  </button>
  {#if children}
    <div
      data-background-media-content
      class="relative z-[1] col-start-1 row-start-1 min-h-0"
    >
      {@render children()}
    </div>
  {/if}
  {#if structuredScript}{@html structuredScript}{/if}
</div>
