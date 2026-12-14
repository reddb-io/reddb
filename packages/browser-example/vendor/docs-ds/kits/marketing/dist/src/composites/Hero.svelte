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

  // The media split answers to the Hero's own width, not the window's
  // (ADR 0021): a Hero in a narrow column or a mockup frame stacks its media
  // exactly as it does on a phone. `3xl` (48rem) and `5xl` (64rem) are the
  // container steps at the lengths of the viewport steps they replace.
  const mediaSpanClasses: Record<HeroMediaSpan, string> = {
    full: "@3xl/hero:grid-cols-1",
    half: "@3xl/hero:grid-cols-2",
    third: "@3xl/hero:grid-cols-[minmax(0,2fr)_minmax(0,1fr)]",
    balanced: "@5xl/hero:grid-cols-[minmax(0,1fr)_minmax(0,0.86fr)]",
  };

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
    class: className,
    ...rest
  }: Props = $props();
  const hasMedia = $derived(Boolean(media ?? image));
</script>

<!-- The section is the Hero's size container: its media split and its display
     type, which the Marketing Theme grows with the container (ADR 0025), both
     answer to the Hero's width. `display` alone measures the viewport: a
     full-screen opening is the document shell's first screen, so its height is
     page chrome (ADR 0021), and it is a height, never a layout step. -->
<section
  {...(rest as Record<string, unknown>)}
  data-hero
  data-hero-scale={scale}
  aria-labelledby={headingId}
  class={`@container/hero relative w-full isolate overflow-hidden ${scale === "display" ? "min-h-svh" : ""} ${className ?? ""}`}
>
  {#if background}
    <div data-hero-background class="absolute inset-0">{@render background()}</div>
  {/if}
  <!-- The content column keeps the Container's width at every scale so the Hero
       aligns with the SiteHeader and the sections that follow it. The Hero owns
       its section inset and the rhythm between its parts (ADR 0024). -->
  <Container class={`relative py-[var(--reddb-spatial-section-inset)] ${scale === "display" ? "flex min-h-svh items-center" : ""}`}>
    <div
      data-hero-layout
      data-hero-media-span={hasMedia ? mediaSpan : undefined}
      class={`grid w-full items-center gap-[var(--reddb-spatial-layout-gap-lg)] ${hasMedia ? mediaSpanClasses[mediaSpan] : ""}`}
    >
      <Stack gap={scale === "standard" ? "layout-sm" : "layout-md"} class="min-w-0">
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
          class={scale === "standard" ? "" : "max-w-4xl"}
        >{#if titleContent}{@render titleContent()}{:else}{title}{/if}</Heading>
        {#if description}<Text data-hero-description ink="muted" class="m-0 max-w-prose">{description}</Text>{/if}
        {#if actions}
          <div data-hero-actions class="flex flex-wrap items-center gap-[var(--reddb-spatial-gap-md)]">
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
          class={`min-w-0 overflow-hidden ${mediaFrame === "rounded" ? "rounded-lg" : ""}`}
        >{#if media}{@render media()}{:else if image}<Image {...image} {priority} class="w-full" />{/if}</div>
      {/if}
    </div>
  </Container>
</section>
