<script module lang="ts">
  import type { Snippet } from "svelte";

  export type { ScrollDeckEffect } from "../core/scroll-deck";

  /** One caller-owned page in a vertical presentation. */
  export interface ScrollDeckSlide {
    /** Concise meaning announced with the slide's position. */
    label: string;
    /** Caller-owned slide content. */
    content: Snippet;
    /** Entry treatment driven by this slide's view timeline. */
    effect?: ScrollDeckEffect;
  }
</script>

<!-- A full-viewport vertical presentation with native snap navigation. -->
<script lang="ts">
import {enhanceSlide,type ScrollDeckEffect} from "../core/scroll-deck";
 import type {ScrollDeckContract} from "../core/contracts/scrolldeck";
  import { quietControl } from "@reddb-io/design-system/base";
  import { untrack } from "svelte";
  import { REDUCED_MOTION_QUERY, useReducedMotion } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "children" | "class" | "onchange">, keyof ScrollDeckContract>, ScrollDeckContract {
    /** Caller-owned slides in stable document order. */
    slides: readonly ScrollDeckSlide[];
    /** Called with the current slide index whenever paging or scrolling changes it. */
    onvaluechange?: (index: number) => void;
    /** Extra classes merged onto the scrolling viewport. */
    class?: string;
  }

  let {
    label,
    slides,
    initialIndex = 0,
    onvaluechange,
    class: className,
    slideClass,
    progressClass,
    ...rest
  }: Props = $props();

  const reducedMotion = useReducedMotion();
  const effectPath =
    typeof globalThis.CSS !== "undefined" && globalThis.CSS.supports("animation-timeline: view()")
      ? "css"
      : "js";
  let viewport = $state<HTMLElement>();
  let panels = $state<HTMLElement[]>([]);
  let active = $state(untrack(() => Math.max(0, Math.min(initialIndex, slides.length - 1))));

  function prefersReducedMotion(): boolean {
    if (reducedMotion.current) return true;
    return typeof globalThis.matchMedia === "function"
      && globalThis.matchMedia(REDUCED_MOTION_QUERY).matches;
  }

  function select(index: number): void {
    const next = Math.max(0, Math.min(index, slides.length - 1));
    if (next === active) return;
    active = next;
    onvaluechange?.(active);
  }

  function navigate(index: number, moveFocus: boolean): void {
    const next = Math.max(0, Math.min(index, slides.length - 1));
    const panel = panels[next];
    if (!panel) return;
    select(next);
    panel.scrollIntoView?.({
      behavior: reducedMotion.current ? "auto" : "smooth",
      block: "start",
    });
    if (moveFocus) panel.focus();
  }

  function page(event: KeyboardEvent, index: number): void {
    if (event.key !== "PageDown" && event.key !== "PageUp") return;
    event.preventDefault();
    navigate(index + (event.key === "PageDown" ? 1 : -1), true);
  }

  function trackScroll(): void {
    if (!viewport || panels.length < 1) return;
    const viewportTop = viewport.getBoundingClientRect().top;
    let closest = 0;
    let distance = Number.POSITIVE_INFINITY;
    for (const [index, panel] of panels.entries()) {
      const candidate = Math.abs(panel.getBoundingClientRect().top - viewportTop);
      if (candidate < distance) {
        closest = index;
        distance = candidate;
      }
    }
    select(closest);
  }
</script>

<div
  bind:this={viewport}
  {...rest}
  data-scroll-deck
  role="region"
  aria-roledescription="slide deck"
  aria-label={label}
  class={`relative h-screen h-dvh overflow-y-auto snap-y snap-mandatory ${className ?? ""}`}
  style:scroll-snap-type="y mandatory"
  onscroll={trackScroll}
>
  {#each slides as slide, index (slide)}
    <!-- svelte-ignore a11y_no_noninteractive_tabindex (presentation slides are deliberate keyboard paging stops) -->
    <!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
    <section
      bind:this={panels[index]}
      use:enhanceSlide={{ effect: slide.effect ?? "rise", reduced: prefersReducedMotion() }}
      data-scroll-deck-slide
      data-scroll-deck-active={index === active ? "" : undefined}
      data-scroll-deck-effect={slide.effect ?? "rise"}
      data-scroll-deck-motion={prefersReducedMotion() ? "none" : (slide.effect ?? "rise")}
      aria-roledescription="slide"
      aria-label={`${index + 1} of ${slides.length} — ${slide.label}`}
      tabindex="0"
      class={`min-h-screen min-h-dvh snap-start focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus ${slideClass ?? ""}`}
      style:scroll-snap-align="start"
      style:scroll-snap-stop="always"
      onkeydown={(event) => page(event, index)}
    >
      {@render slide.content()}
    </section>
  {/each}

  <nav
    data-scroll-deck-progress
    aria-label={`${label} slide progress`}
    class={`fixed right-[var(--reddb-spatial-inset-md)] top-1/2 z-[var(--reddb-layer-raised)] flex -translate-y-1/2 flex-col gap-[var(--reddb-spatial-gap-sm)] ${progressClass ?? ""}`}
  >
    {#each slides as slide, index (slide)}
      <button
        data-scroll-deck-dot
        type="button"
        aria-label={`Go to slide ${index + 1}: ${slide.label}`}
        aria-current={index === active ? "step" : undefined}
        class={quietControl({
          ink: "inherit",
          class: "group inline-flex size-[var(--reddb-spatial-control-height-sm)] items-center justify-center rounded-full",
        })}
        onclick={() => navigate(index, false)}
      ><span
          aria-hidden="true"
          class="size-3 rounded-full border border-current bg-current opacity-60 group-aria-[current=step]:opacity-100"
        ></span><span class="sr-only">{slide.label}</span></button>
    {/each}
  </nav>
</div>
