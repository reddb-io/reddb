<script module lang="ts">
export * from "../core/models/seohead";
</script>

<!-- The page head a search engine and a link preview read: title,
     description, canonical, robots, Open Graph, Twitter card, hreflang
     alternates and optional JSON-LD. Pure SSR output: it holds no state, runs
     no effect and hydrates nothing but its own head nodes. In development it
     warns when the final title, the description or the canonical URL breaks
     the SEO limits the static lint enforces. -->
<script lang="ts">
import type {SeoImage,SeoAlternate,SeoArticle,SeoFeed,SeoTwitter,SeoType} from "../core/models/seohead";
 import type {SeoHeadContract} from "../core/contracts/seohead";
  import { isAbsoluteUrl, type JsonLdDocument, type JsonLdNode } from "@reddb-io/design-system/base";
  import { untrack } from "svelte";
  import JsonLd from "../primitives/JsonLd.svelte";
  import { formatSeoTitle, hreflangToOgLocale, validateSeo, warnSeo } from "../seo";

  interface Props extends SeoHeadContract {
  }

  const {
    title,
    titleTemplate,
    description,
    canonical,
    robots,
    author,
    themeColor,
    type = "website",
    siteName,
    image,
    locale = "en_US",
    alternates = [],
    prev,
    next,
    feeds = [],
    twitter = {},
    article,
    jsonLd,
  }: Props = $props();

  const documentTitle = $derived(formatSeoTitle(title, titleTemplate));
  const card = $derived(twitter.card ?? (image ? "summary_large_image" : "summary"));
  const alternateLocales = $derived(
    [...new Set(
      alternates
        .map((alternate) => hreflangToOgLocale(alternate.hreflang))
        .filter((value): value is string => value !== undefined && value !== locale),
    )],
  );

  // Development only, and during SSR too: the head is SSR output, so this is
  // the one place a broken title, description or canonical can be named.
  untrack(() => {
    const issues = validateSeo({ title: documentTitle, description, canonical });
    const extraIssues = [
      ...(image && !isAbsoluteUrl(image.url)
        ? [`image.url must be an absolute http(s) URL, got "${image.url}"`]
        : []),
      ...(prev && !isAbsoluteUrl(prev)
        ? [`prev must be an absolute http(s) URL, got "${prev}"`]
        : []),
      ...(next && !isAbsoluteUrl(next)
        ? [`next must be an absolute http(s) URL, got "${next}"`]
        : []),
    ];
    warnSeo("SeoHead", [...issues.map((issue) => issue.message), ...extraIssues]);
  });
</script>

<svelte:head>
  <title>{documentTitle}</title>
  <meta name="description" content={description} />
  <link rel="canonical" href={canonical} />
  {#if robots}<meta name="robots" content={robots} />{/if}
  {#if author}<meta name="author" content={author} />{/if}
  {#if themeColor}<meta name="theme-color" content={themeColor} />{/if}
  {#if prev}<link rel="prev" href={prev} />{/if}
  {#if next}<link rel="next" href={next} />{/if}
  {#each alternates as alternate (alternate.hreflang)}
    <link rel="alternate" hreflang={alternate.hreflang} href={alternate.href} />
  {/each}
  {#each feeds as feed (feed.href)}
    <link rel="alternate" type={feed.type} title={feed.title} href={feed.href} />
  {/each}
  <meta property="og:type" content={type} />
  <meta property="og:title" content={title} />
  <meta property="og:description" content={description} />
  <meta property="og:url" content={canonical} />
  <meta property="og:locale" content={locale} />
  {#each alternateLocales as altLocale (altLocale)}
    <meta property="og:locale:alternate" content={altLocale} />
  {/each}
  {#if siteName}<meta property="og:site_name" content={siteName} />{/if}
  {#if image}
    <meta property="og:image" content={image.url} />
    {#if image.url.startsWith("https://")}<meta property="og:image:secure_url" content={image.url} />{/if}
    <meta property="og:image:width" content={String(image.width)} />
    <meta property="og:image:height" content={String(image.height)} />
    <meta property="og:image:alt" content={image.alt} />
    {#if image.type}<meta property="og:image:type" content={image.type} />{/if}
  {/if}
  {#if type === "article" && article}
    {#if article.publishedTime}<meta property="article:published_time" content={article.publishedTime} />{/if}
    {#if article.modifiedTime}<meta property="article:modified_time" content={article.modifiedTime} />{/if}
    {#if article.section}<meta property="article:section" content={article.section} />{/if}
    {#each article.authors ?? [] as articleAuthor}<meta property="article:author" content={articleAuthor} />{/each}
    {#each article.tags ?? [] as tag}<meta property="article:tag" content={tag} />{/each}
  {/if}
  <meta name="twitter:card" content={card} />
  <meta name="twitter:title" content={title} />
  <meta name="twitter:description" content={description} />
  {#if twitter.site}<meta name="twitter:site" content={twitter.site} />{/if}
  {#if twitter.creator}<meta name="twitter:creator" content={twitter.creator} />{/if}
  {#if image}
    <meta name="twitter:image" content={image.url} />
    <meta name="twitter:image:alt" content={image.alt} />
  {/if}
</svelte:head>

{#if jsonLd}<JsonLd data={jsonLd} />{/if}
