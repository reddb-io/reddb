<script module lang="ts">
export * from "../core/models/editorialarticle";
</script>

<!-- A long-form reading surface. The DS owns readable measure, hierarchy,
     the body's document styling (the Base Prose), and related discovery; the Product Surface owns prose,
     publishing metadata, routing, SEO, and engagement behaviour. -->
<script lang="ts">
import type {EditorialArticleTag,EditorialArticleStructuredData} from "../core/models/editorialarticle";
 import type {EditorialArticleContract} from "../core/contracts/editorialarticle";
  import { Container, Eyebrow, Heading, Link, Prose, Stack, Text } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import JsonLd from "../primitives/JsonLd.svelte";
  import { article, blogPosting, techArticle } from "../structured-data";
  import BlogArchive, { type BlogArchivePost } from "./BlogArchive.svelte";
  import { editorialArticle } from "./editorial-article.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class" | "title">, keyof EditorialArticleContract>, EditorialArticleContract {
    /**
     * The article prose, rendered at a readable measure with the DS rhythm for headings, lists,
     * quotes, code and figures.
     */
    children: Snippet;
    /**
     * Caller-owned engagement area, such as reactions or sharing, rendered after the tags; omitted,
     * none is rendered.
     */
    engagement?: Snippet;
    /** Extra classes, merged over the root `<article>`'s own. */
    class?: string;
  }

  const {
    title,
    level = 1,
    description,
    category,
    categoryHref,
    publishedAt,
    publishedLabel,
    modifiedAt,
    modifiedLabel,
    author,
    authorHref,
    readingLabel,
    children,
    engagement,
    tags = [],
    related = [],
    relatedKicker = "Keep reading",
    relatedHeading = "More from the engine.",
    structuredData,
    class: className,
    ...rest
  }: Props = $props();
  const instanceId = $props.id();
  const relatedHeadingId = `${instanceId}-related-heading`;
  const relatedLevel = $derived(Math.min(level + 1, 6) as 1 | 2 | 3 | 4 | 5 | 6);
  const styles = $derived(editorialArticle());
  const structured = $derived.by(() => {
    if (!structuredData) return undefined;
    const base = {
      title,
      description,
      url: structuredData.url,
      publishedAt,
      modifiedAt: structuredData.modifiedAt ?? modifiedAt,
      author: authorHref ? { name: author, url: authorHref } : author,
      image: structuredData.image,
      category,
      tags,
      publisher: structuredData.publisher,
      inLanguage: structuredData.inLanguage,
      wordCount: structuredData.wordCount,
      timeRequired: structuredData.timeRequired,
      speakable: structuredData.speakable,
      about: structuredData.about,
    };
    if (structuredData.type === "TechArticle") {
      return techArticle({
        ...base,
        proficiencyLevel: structuredData.proficiencyLevel,
        dependencies: structuredData.dependencies,
      });
    }
    return structuredData.type === "Article" ? article(base) : blogPosting(base);
  });
</script>

<article
  {...(rest as Record<string, unknown>)}
  data-editorial-article
  class={styles.root({ class: className })}
>
  <Container class={styles.container()}>
    <header class={styles.header()}>
      <div class={styles.meta()} data-editorial-article-meta>
        {#if categoryHref}<Link href={categoryHref}>{category}</Link>{:else}{category}{/if}
        · <time datetime={publishedAt}>{publishedLabel}</time>{#if modifiedAt && modifiedLabel} · Updated <time datetime={modifiedAt}>{modifiedLabel}</time>{/if} · <address class="inline not-italic">By {#if authorHref}<Link href={authorHref} rel="author">{author}</Link>{:else}{author}{/if}</address> · {readingLabel}
      </div>
      <div class={styles.heading()} data-editorial-article-heading>
        <Heading {level} role="title" class={styles.title()}>{title}</Heading>
        <Text ink="muted" class={styles.description()}>{description}</Text>
      </div>
    </header>

    <Prose class={styles.prose()} data-editorial-prose>
      {@render children()}
    </Prose>

    {#if tags.length}
      <nav aria-label="Article tags" data-editorial-tags>
        <ul class={`m-0 list-none p-0 ${styles.tags()}`}>
          {#each tags as tag (tag.id)}
            <li><Link href={tag.href} rel="tag" class={styles.tag()}>#{tag.label}</Link></li>
          {/each}
        </ul>
      </nav>
    {/if}

    {#if engagement}
      <div class={styles.engagement()} data-editorial-engagement>
        {@render engagement()}
      </div>
    {/if}

    {#if related.length}
      <section class={styles.related()} aria-labelledby={relatedHeadingId} data-editorial-related>
        <Stack gap="layout-md">
          <div>
            <Eyebrow class={styles.relatedKicker()}>{relatedKicker}</Eyebrow>
            <Heading level={relatedLevel} role="title" id={relatedHeadingId} class={styles.relatedHeading()}>{relatedHeading}</Heading>
          </div>
          <BlogArchive posts={related} numbered level={Math.min(relatedLevel + 1, 6) as 2 | 3 | 4 | 5 | 6} />
        </Stack>
      </section>
    {/if}
  </Container>
  {#if structured}<JsonLd data={structured} placement="inline" />{/if}
</article>
