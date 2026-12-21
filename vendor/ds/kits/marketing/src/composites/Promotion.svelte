<!-- A reusable promotional offer; campaign content and page placement remain caller-owned. -->
<script lang="ts">
 import type {PromotionContract} from "../core/contracts/promotion";
  import {
    Card,
    Eyebrow,
    Heading,
    Text,
    type SectionHeadingLevel,
  } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import HeroCta from "./HeroCta.svelte";
  import { promotion, PROMOTION_ACTION_SIZE } from "./promotion.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "children" | "class" | "title">, keyof PromotionContract>, PromotionContract {
    /** Caller-owned promotional visual with its own accessible alternative. */
    media?: Snippet;
    /** Extra classes merged onto the root Card. */
    class?: string;
  }

  const instanceId = $props.id();
  const headingId = `${instanceId}-title`;
  const {
    title,
    description,
    eyebrow,
    level = 2,
    href,
    actionLabel,
    size = "md",
    "data-track": dataTrack,
    "data-track-location": dataTrackLocation,
    "data-track-label": dataTrackLabel,
    media,
    class: className,
    ...rest
  }: Props = $props();
  const styles = $derived(promotion({ size, media: Boolean(media) }));
</script>

{#snippet action()}
  <HeroCta
    {href}
    size={PROMOTION_ACTION_SIZE[size]}
    data-track={dataTrack}
    data-track-location={dataTrackLocation}
    data-track-label={dataTrackLabel}
  >{actionLabel}</HeroCta>
{/snippet}

<Card
  {...(rest as Record<string, unknown>)}
  data-promotion
  data-size={size}
  role="region"
  aria-labelledby={headingId}
  variant="plain"
  padding="none"
  class={styles.root({ class: className })}
>
  <!-- The offer answers to its own width: copy and media share a
       row from the `2xl` container step (42rem). Its type is the Theme's
       eyebrow, title and body roles. -->
  <div data-promotion-frame class={styles.frame()}>
    <div data-promotion-layout class={styles.layout()}>
      <div data-promotion-copy class={styles.copy()}>
        <div data-promotion-heading class={styles.heading()}>
          {#if eyebrow}<Eyebrow data-promotion-eyebrow class="m-0">{eyebrow}</Eyebrow>{/if}
          <Heading {level} role={size === "xs" ? "heading" : size === "lg" ? "display" : "title"} id={headingId} data-promotion-title class={styles.title()}>{title}</Heading>
          {#if description}<Text data-promotion-description ink="muted" class={styles.description()}>{description}</Text>{/if}
        </div>
        <div data-promotion-actions>{@render action()}</div>
      </div>
      {#if media}
        <div data-promotion-media class={styles.media()}>{@render media()}</div>
      {/if}
    </div>
  </div>
</Card>
