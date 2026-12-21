<!-- A stable marketing feature relationship; the Product Application authors the story. -->
<script lang="ts">
 import type {FeatureSectionContract} from "../core/contracts/featuresection";
  import {
    Image,
    MediaObject,
    Stack,
    type ImageAsset,
    type SectionHeadingLevel,
  } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import ContentSection from "./ContentSection.svelte";
  import {
    featureSection,
    type FeatureSectionMediaSide,
  } from "./feature-section.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class" | "title">, keyof FeatureSectionContract>, FeatureSectionContract {
    /**
     * Caller-owned visual, including its accessible alternative. Optional when `image` is given;
     * one of the two is required.
     */
    media?: Snippet;
    /** The story body beside the media; omitted, no body area is rendered. */
    children?: Snippet;
    /**
     * Caller-owned links or buttons in a wrapping row below the body; omitted, none is rendered.
     */
    actions?: Snippet;
    /** Extra classes, merged over the root section's own. */
    class?: string;
  }

  const {
    title,
    description,
    eyebrow,
    level = 2,
    media,
    image,
    priority = false,
    mediaSide = "start",
    size = "md",
    children: body,
    actions,
    class: className,
    ...rest
  }: Props = $props();
  const styles = $derived(featureSection({ mediaSide, size }));
</script>

{#snippet featureMedia()}
  <div data-feature-section-media>
    {#if media}
      {@render media()}
    {:else if image}
      <Image {...image} {priority} class="w-full" />
    {/if}
  </div>
{/snippet}

<ContentSection
  {...(rest as Record<string, unknown>)}
  data-feature-section
  {title}
  {description}
  {eyebrow}
  {level}
  {size}
  class={styles.root({ class: className })}
>
  <MediaObject
    media={featureMedia}
    align="center"
    gap="lg"
    data-feature-section-layout
    mediaClass={styles.media()}
    contentClass={styles.content()}
    class={styles.layout()}
  >
    <Stack data-feature-section-story class={styles.story()}>
      {#if body}
        <div data-feature-section-body class={styles.body()}>{@render body()}</div>
      {/if}
      {#if actions}
        <div data-feature-section-actions class={styles.actions()}>{@render actions()}</div>
      {/if}
    </Stack>
  </MediaObject>
</ContentSection>
