<!-- A quotation whose person and native attribution relationship travel together. -->
<script lang="ts">
 import type {TestimonialContract} from "../core/contracts/testimonial";
  import { Avatar, Card, MediaObject, Stack } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import JsonLd from "../primitives/JsonLd.svelte";
  import { review } from "../structured-data";
  import { testimonial } from "./testimonial.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class" | "role">, keyof TestimonialContract>, TestimonialContract {
    /** Optional caller-owned native actions related to the story. */
    actions?: Snippet;
    /** Extra classes merged over the root `figure`'s own. */
    class?: string;
  }

  const {
    quote,
    author,
    role,
    cite,
    avatarSrc,
    avatarFallback,
    structuredData,
    actions,
    class: className,
    ...rest
  }: Props = $props();
  const styles = $derived(testimonial());
  const structured = $derived(
    structuredData
      ? review({
          author,
          reviewBody: quote,
          itemReviewed: structuredData.itemReviewed,
          ratingValue: structuredData.ratingValue,
          bestRating: structuredData.bestRating,
          datePublished: structuredData.datePublished,
          url: cite,
        })
      : undefined,
  );
</script>

{#snippet portrait()}
  <Avatar src={avatarSrc} name={author} fallback={avatarFallback} />
{/snippet}

<figure
  {...(rest as Record<string, unknown>)}
  data-testimonial
  class={styles.root({ class: className })}
>
  <Card class={styles.card()}>
    <blockquote {cite} data-testimonial-quote class={styles.quote()}>
      <p>{quote}</p>
    </blockquote>
  </Card>

  <figcaption data-testimonial-attribution class={styles.attribution()}>
    <Stack gap="md">
      <MediaObject media={portrait} align="center" gap="md">
        <div class={styles.person()}>
          <cite data-testimonial-author class={`block not-italic ${styles.author()}`}>{author}</cite>
          {#if role}<p data-testimonial-role class={styles.role()}>{role}</p>{/if}
        </div>
      </MediaObject>
      {#if actions}
        <div data-testimonial-actions class={styles.actions()}>{@render actions()}</div>
      {/if}
    </Stack>
  </figcaption>
</figure>
{#if structured}<JsonLd data={structured} placement="inline" />{/if}
