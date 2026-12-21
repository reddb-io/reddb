<script module lang="ts">
  import type { Snippet } from "svelte";

  export interface BlogCarouselItem {
    /** Stable consumer-owned article identity. */
    id: string;
    title: string;
    href: string;
    excerpt?: string;
    category?: string;
    /** Caller-owned cover image, including its accessible alternative. */
    media?: Snippet;
  }
</script>

<!-- A CSS-only horizontal editorial rail with native scroll snapping. -->
<script lang="ts">
 import type {BlogCarouselContract} from "../core/contracts/blogcarousel";
  import { quietControl } from "@reddb-io/design-system/base";
  import { Card, Link, type SectionHeadingLevel } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import { blogCarousel } from "./editorial.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class">, keyof BlogCarouselContract>, BlogCarouselContract {
    /**
     * Articles in scroll order, one snap-aligned card each; `media` and `category` are optional per
     * card.
     */
    items: readonly BlogCarouselItem[];
    /** Extra classes, merged over the root section's own. */
    class?: string;
  }

  const {
    label,
    items,
    level = 3,
    class: className,
    itemClass,
    ...rest
  }: Props = $props();
  const styles = $derived(blogCarousel());
</script>

<section
  {...(rest as Record<string, unknown>)}
  data-blog-carousel
  aria-label={label}
  class={styles.root({ class: className })}
>
  <ol
    data-blog-carousel-track
    class={styles.track()}
    style:scroll-snap-type="x mandatory"
  >
    {#each items as item (item.id)}
      <li
        data-blog-carousel-item
        data-blog-carousel-item-id={item.id}
        class={styles.item({ class: itemClass })}
        style:scroll-snap-align="start"
        style:scroll-snap-stop="always"
      >
        <Card variant="outline" padding="none" class={styles.card()}>
          <Link
            href={item.href}
            class={quietControl({ ink: "foreground", class: "block h-full no-underline" })}
          >
            {#if item.media}
              <div data-blog-carousel-media class={styles.media()}>{@render item.media()}</div>
            {/if}
            <div data-blog-carousel-content class={styles.content()}>
              {#if item.category}<p class={styles.category()}>{item.category}</p>{/if}
              {#if level === 1}<h1 class={styles.title()}>{item.title}</h1>
              {:else if level === 2}<h2 class={styles.title()}>{item.title}</h2>
              {:else if level === 3}<h3 class={styles.title()}>{item.title}</h3>
              {:else if level === 4}<h4 class={styles.title()}>{item.title}</h4>
              {:else if level === 5}<h5 class={styles.title()}>{item.title}</h5>
              {:else}<h6 class={styles.title()}>{item.title}</h6>{/if}
              {#if item.excerpt}<p class={styles.excerpt()}>{item.excerpt}</p>{/if}
            </div>
          </Link>
        </Card>
      </li>
    {/each}
  </ol>
</section>
