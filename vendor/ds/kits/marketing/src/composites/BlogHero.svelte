<!-- A cover-led editorial feature whose complete surface is one accessible link. -->
<script lang="ts">
 import type {BlogHeroContract} from "../core/contracts/bloghero";
  import { quietControl } from "@reddb-io/design-system/base";
  import {
    Image,
    Link,
    type ImageAsset,
    type SectionHeadingLevel,
  } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAnchorAttributes } from "svelte/elements";
  import { blogHero } from "./editorial.variants";

  interface Props extends Omit<Omit<HTMLAnchorAttributes, "children" | "class" | "href" | "media" | "title">, keyof BlogHeroContract>, BlogHeroContract {
    /** Caller-owned cover image, including its accessible alternative. */
    media?: Snippet;
    /** Extra classes, merged over the link root's own. */
    class?: string;
  }

  const {
    href,
    title,
    eyebrow,
    excerpt,
    level = 2,
    media,
    image,
    priority = false,
    class: className,
    ...rest
  }: Props = $props();
  const styles = $derived(blogHero());
</script>

<Link
  {...rest}
  {href}
  data-blog-hero
  class={quietControl({ ink: "foreground", class: styles.root({ class: className }) })}
>
  <div data-blog-hero-layout class={styles.layout()}>
    {#if media}
      <div data-blog-hero-media class={styles.media()}>{@render media()}</div>
    {:else if image}
      <div data-blog-hero-media class={styles.media()}><Image {...image} {priority} class="w-full" /></div>
    {/if}
    <div data-blog-hero-content class={styles.content()}>
      {#if eyebrow}<p data-blog-hero-eyebrow class={styles.eyebrow()}>{eyebrow}</p>{/if}
      {#if level === 1}<h1 class={styles.title()}>{title}</h1>
      {:else if level === 2}<h2 class={styles.title()}>{title}</h2>
      {:else if level === 3}<h3 class={styles.title()}>{title}</h3>
      {:else if level === 4}<h4 class={styles.title()}>{title}</h4>
      {:else if level === 5}<h5 class={styles.title()}>{title}</h5>
      {:else}<h6 class={styles.title()}>{title}</h6>{/if}
      {#if excerpt}<p data-blog-hero-excerpt class={styles.excerpt()}>{excerpt}</p>{/if}
    </div>
  </div>
</Link>
