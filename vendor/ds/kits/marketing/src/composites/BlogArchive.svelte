<script module lang="ts">
export * from "../core/models/blogarchive";
</script>

<!-- A chronological editorial index. Content, taxonomy, URLs, and date
     formatting remain owned by the consuming Product Surface. -->
<script lang="ts">
import type {BlogArchivePost} from "../core/models/blogarchive";
 import type {BlogArchiveContract} from "../core/contracts/blogarchive";
  import { quietControl } from "@reddb-io/design-system/base";
  import { Icon, Link } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import JsonLd from "../primitives/JsonLd.svelte";
  import { itemList } from "../structured-data";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLOListElement>, "children" | "class">, keyof BlogArchiveContract>, BlogArchiveContract {
    /** Extra classes, merged onto the root `<ol>`. */
    class?: string;
  }

  const { posts, numbered = false, level = 3, structuredData = false, class: className, ...rest }: Props = $props();
  const structured = $derived.by(() => {
    if (!structuredData) return undefined;
    const opts = structuredData === true ? {} : structuredData;
    return itemList(
      posts.map((post) => ({ name: post.title, url: post.href, description: post.excerpt })),
      { name: opts.name, origin: opts.origin },
    );
  });
</script>

<!-- The list is its own size container: the date gutter widens and
     the trailing arrow appears from the `xl` container step (36rem), so an
     archive in a narrow column reads as it does on a phone. Every size, weight
     and tracking is a Theme type role: the issue number is the
     display role, which the Marketing Theme grows with the list's width. -->
<ol
  {...(rest as Record<string, unknown>)}
  data-blog-archive
  data-blog-archive-numbered={numbered}
  class={["@container/blog-archive w-full m-0 list-none border-t border-muted p-0", className]}
>
  {#each posts as post, index (post.id)}
    {@const showDate = numbered || index === 0 || posts[index - 1]!.publishedAt.slice(0, 7) !== post.publishedAt.slice(0, 7)}
    <li data-blog-archive-post data-blog-archive-post-id={post.id} class="border-b border-muted">
      <article>
      <Link
        href={post.href}
        class={quietControl({
          ink: "foreground",
          class: "group grid min-w-0 grid-cols-[3.75rem_minmax(0,1fr)] gap-[var(--reddb-spatial-gap-lg)] px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-inset-lg)] no-underline @xl/blog-archive:grid-cols-[5.5rem_minmax(0,1fr)_auto]",
        })}
      >
        <span
          class="row-span-2 text-start"
          data-blog-archive-date
          data-blog-archive-date-group={showDate ? "start" : "continuation"}
          aria-hidden={showDate ? undefined : "true"}
        >
          {#if numbered}
            <span class="text-display text-ink-muted group-hover:text-primary-text">
              {String(index + 1).padStart(2, "0")}
            </span>
          {:else if showDate}
            <span class="block text-heading uppercase text-ink-muted">
              {post.monthLabel}
            </span>
            <span class="mt-1 block text-caption numeric text-ink-muted">{post.yearLabel}</span>
          {/if}
        </span>

        <span class="min-w-0">
          <span class="block text-eyebrow uppercase numeric text-ink-muted">
            {post.category} · <time datetime={post.publishedAt}>{post.publishedLabel}</time>
            {#if post.readingLabel} · {post.readingLabel}{/if}
          </span>
          {#if level === 2}<h2 class="m-0 mt-[var(--reddb-spatial-gap-sm)] block text-heading text-foreground">{post.title}</h2>
          {:else if level === 3}<h3 class="m-0 mt-[var(--reddb-spatial-gap-sm)] block text-heading text-foreground">{post.title}</h3>
          {:else if level === 4}<h4 class="m-0 mt-[var(--reddb-spatial-gap-sm)] block text-heading text-foreground">{post.title}</h4>
          {:else if level === 5}<h5 class="m-0 mt-[var(--reddb-spatial-gap-sm)] block text-heading text-foreground">{post.title}</h5>
          {:else}<h6 class="m-0 mt-[var(--reddb-spatial-gap-sm)] block text-heading text-foreground">{post.title}</h6>{/if}
          {#if post.excerpt}
            <span class="mt-[var(--reddb-spatial-gap-sm)] block max-w-[46rem] text-body text-ink-muted">
              {post.excerpt}
            </span>
          {/if}
        </span>

        <span class="hidden self-center text-caption text-ink-muted transition-transform group-hover:translate-x-1 group-hover:text-primary-text motion-reduce:transition-none motion-reduce:group-hover:translate-x-0 @xl/blog-archive:inline" aria-hidden="true">
          <Icon icon="arrow-right" size="text" class="rtl:-scale-x-100" />
        </span>
      </Link>
      </article>
    </li>
  {/each}
</ol>
{#if structured}<JsonLd data={structured} placement="inline" />{/if}
