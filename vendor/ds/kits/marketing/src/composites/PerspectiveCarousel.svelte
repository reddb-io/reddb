<script lang="ts">
 import type {PerspectiveCarouselContract} from "../core/contracts/perspectivecarousel";
  import { Card, Carousel, Image } from "@reddb-io/design-system/base";
  import type { CarouselSlide } from "@reddb-io/design-system/base";
  import { perspectiveCarousel } from "./lab-interactions.variants";
  interface Props extends PerspectiveCarouselContract {
    /** Reports the selected index after navigation or automatic rotation. */
    onvaluechange?: (index: number) => void;
    /** Classes merged onto the canonical carousel region. */
    class?: string;
  }
  let { label, slides, initialIndex = 0, autoplay = false, interval = 5000,
    onvaluechange, priority = false, emptyLabel = "No slides to display.", class: className, cardClass }: Props = $props();
  const styles = perspectiveCarousel();
  function offset(index: number, active: number, count: number) {
    if (index === active) return 0;
    const forward = (index - active + count) % count;
    return forward <= count / 2 ? forward : forward - count;
  }
</script>

<Carousel data-perspective-carousel {label} {slides} {initialIndex} {autoplay} {interval} {onvaluechange} {priority}
  class={styles.root({ class: className })}>
  {#snippet viewport({ active, firstIndex })}
    <div class={styles.viewport()}>
      {#each slides as slide, index (slide)}
        {@const distance = offset(index, active, slides.length)}
        {@const current = distance === 0}
        <div data-perspective-slide={index} data-active={current} role="group" aria-roledescription="slide"
          aria-label={`${index + 1} of ${slides.length}: ${slide.label}`} aria-hidden={!current} inert={!current}
          class={styles.slide({ class: current ? "" : "motion-reduce:invisible" })}
          style:z-index={current ? 2 : 1}
          style:opacity={Math.abs(distance) > 1 ? 0 : 1}
          style:visibility={Math.abs(distance) > 1 ? "hidden" : undefined}
          style:--perspective-slide-transform={current ? "translateX(0) rotateY(0deg) scale(1)" : `translateX(${distance * 35}%) rotateY(${distance * -28}deg) scale(.82)`}>
          <Card class={styles.surface({ class: cardClass })}>
            {#if slide.content}{@render slide.content()}
            {:else if slide.image}<Image {...slide.image} priority={priority && index === firstIndex} class="w-full" />{/if}
          </Card>
        </div>
      {:else}
        <p class={styles.empty()}>{emptyLabel}</p>
      {/each}
    </div>
  {/snippet}
</Carousel>
