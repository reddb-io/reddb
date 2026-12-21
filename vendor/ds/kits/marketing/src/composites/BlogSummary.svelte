<script module lang="ts">
  import type { Snippet } from "svelte";

  export interface BlogSummaryPost {
    /** Stable consumer-owned identity. */
    id: string;
    title: string;
    href: string;
    excerpt?: string;
    /** Machine-readable publication date. */
    publishedAt: string;
    /** Caller-formatted visible publication date. */
    publishedLabel: string;
    author?: string;
    /** Caller-owned media, including its accessible alternative. */
    media?: Snippet;
  }
</script>

<script lang="ts">
 import type {BlogSummaryContract} from "../core/contracts/blogsummary";
  import {
    Card,
    GridList,
    Link,
    Stack,
    type GridListColumn,
    type SectionHeadingLevel,
  } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import JsonLd from "../primitives/JsonLd.svelte";
  import { itemList } from "../structured-data";
  import ContentSection from "./ContentSection.svelte";
  import { blogSummary } from "./content-discovery.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class" | "title">, keyof BlogSummaryContract>, BlogSummaryContract {
    /** Posts in display order, one card each in the grid. */
    posts: readonly BlogSummaryPost[];
    /** Extra classes, merged over the section root's own. */
    class?: string;
  }

  const {
    title,
    description,
    level = 2,
    posts,
    columns = 3,
    structuredData = false,
    class: className,
    ...rest
  }: Props = $props();
  const articleLevel = $derived(Math.min(level + 1, 6));
  const styles = $derived(blogSummary());
  const structured = $derived.by(() => {
    if (!structuredData) return undefined;
    const opts = structuredData === true ? {} : structuredData;
    return itemList(
      posts.map((post) => ({ name: post.title, url: post.href, description: post.excerpt })),
      { name: title, origin: opts.origin },
    );
  });
</script>

<ContentSection
  {...(rest as Record<string, unknown>)}
  data-blog-summary
  {title}
  {description}
  {level}
  class={styles.root({ class: className })}
>
  <GridList data-blog-summary-list {columns} gap="lg" class={styles.list()}>
    {#each posts as post (post.id)}
      <li data-blog-summary-post data-blog-summary-post-id={post.id} class={styles.post()}>
        <article>
          <Card class={styles.card()}>
            <Stack gap="md" class={styles.content()}>
              {#if post.media}
                <div data-blog-summary-media class={styles.media()}>{@render post.media()}</div>
              {/if}
              <div data-blog-summary-metadata class={styles.metadata()}>
                <time datetime={post.publishedAt}>{post.publishedLabel}</time>
                {#if post.author}<span>{post.author}</span>{/if}
              </div>
              {#if articleLevel === 2}<h2 class={styles.title()}><Link href={post.href}>{post.title}</Link></h2>
              {:else if articleLevel === 3}<h3 class={styles.title()}><Link href={post.href}>{post.title}</Link></h3>
              {:else if articleLevel === 4}<h4 class={styles.title()}><Link href={post.href}>{post.title}</Link></h4>
              {:else if articleLevel === 5}<h5 class={styles.title()}><Link href={post.href}>{post.title}</Link></h5>
              {:else}<h6 class={styles.title()}><Link href={post.href}>{post.title}</Link></h6>{/if}
              {#if post.excerpt}
                <p data-blog-summary-excerpt class={styles.excerpt()}>{post.excerpt}</p>
              {/if}
            </Stack>
          </Card>
        </article>
      </li>
    {/each}
  </GridList>
  {#if structured}<JsonLd data={structured} placement="inline" />{/if}
</ContentSection>
