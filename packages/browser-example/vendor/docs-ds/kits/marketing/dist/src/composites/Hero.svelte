<!-- A canonical attention boundary; the Product Application supplies every word and action. -->
<script module lang="ts">
export * from "../core/models/hero";
</script>

<script lang="ts">
import type {HeroEyebrowStyle,HeroMediaSpan,HeroMediaFrame,HeroScale} from "../core/models/hero";
 import type {HeroContract} from "../core/contracts/hero";
  import {
    Container,
    Eyebrow,
    Heading,
    Image,
    Stack,
    Text,
    type ImageAsset,
  } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { hero } from "./hero.variants";

  const HERO_LEVELS = [1, 2, 3, 4, 5, 6] as const;
  type HeroLevel = (typeof HERO_LEVELS)[number];

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class" | "title">, keyof HeroContract>, HeroContract {
    /** Caller-owned inline title treatment when the plain string needs deliberate line breaks. */
    titleContent?: Snippet;
    /** Caller-owned links or controls, commonly including HeroCta. */
    actions?: Snippet;
    /** Caller-owned supporting proof below the primary action. */
    footer?: Snippet;
    /** Caller-owned visual with its own accessible alternative. */
    media?: Snippet;
    /** Caller-owned background media, including its own scrim and media controls. */
    background?: Snippet;
    /** Extra classes merged onto the root `section`, which is the Hero's size container. */
    class?: string;
  }

  const instanceId = $props.id();
  const headingId = `${instanceId}-title`;
  const {
    title,
    titleContent,
    description,
    eyebrow,
    eyebrowStyle = "plain",
    level = 1,
    actions,
    footer,
    media,
    image,
    priority = false,
    background,
    mediaSpan = "half",
    mediaFrame = "rounded",
    scale = "standard",
    size = "md",
    class: className,
    ...rest
  }: Props = $props();
  const hasMedia = $derived(Boolean(media ?? image));
  // The media split applies only when there is media to split against.
  const styles = $derived(hero({ size, scale, mediaFrame, mediaSpan: hasMedia ? mediaSpan : undefined }));
</script>

<!-- The section is the Hero's size container: its media split and its display
     type, which the Marketing Theme grows with the container, both
     answer to the Hero's width. `display` alone measures the viewport: a
     full-screen opening is the document shell's first screen, so its height is
     page chrome, and it is a height, never a layout step. -->
<section
  {...(rest as Record<string, unknown>)}
  data-hero
  data-hero-scale={scale}
  data-size={size}
  aria-labelledby={headingId}
  class={styles.root({ class: className })}
>
  {#if background}
    <div data-hero-background class={styles.background()}>{@render background()}</div>
  {/if}
  <!-- The content column keeps the Container's width at every scale so the Hero
       aligns with the SiteHeader and the sections that follow it. The Hero owns
       its section inset and the rhythm between its parts. -->
  <Container class={styles.container()}>
    <div
      data-hero-layout
      data-hero-media-span={hasMedia ? mediaSpan : undefined}
      class={styles.layout()}
    >
      <Stack data-hero-content class={styles.content()}>
        {#if eyebrow}
          <Eyebrow
            data-hero-eyebrow
            data-hero-eyebrow-style={eyebrowStyle}
            class={eyebrowStyle === "badge"
              ? "m-0 inline-flex w-fit items-center gap-[var(--reddb-spatial-gap-sm)] border border-primary/50 bg-primary/10 p-[var(--reddb-spatial-inset-sm)] text-primary-text"
              : "m-0"}
          >
            {#if eyebrowStyle === "badge"}<span class="h-2 w-2 bg-primary" aria-hidden="true"></span>{/if}
            {eyebrow}
          </Eyebrow>
        {/if}
        <!-- Type is the Theme's: the title role for a standard Hero, the display
             role for headline and display, sized by the Marketing scale. -->
        <Heading
          {level}
          role={scale === "standard" ? "title" : "display"}
          id={headingId}
          data-hero-title
          class={styles.title()}
        >{#if titleContent}{@render titleContent()}{:else}{title}{/if}</Heading>
        {#if description}<Text data-hero-description ink="muted" class={styles.description()}>{description}</Text>{/if}
        {#if actions}
          <div data-hero-actions class={styles.actions()}>
            {@render actions()}
          </div>
        {/if}
        {#if footer}
          <div data-hero-footer>{@render footer()}</div>
        {/if}
      </Stack>
      {#if hasMedia}
        <div
          data-hero-media
          data-hero-media-frame={mediaFrame}
          class={styles.media()}
        >{#if media}{@render media()}{:else if image}<Image {...image} {priority} class="w-full" />{/if}</div>
      {/if}
    </div>
  </Container>
</section>
