<script module lang="ts">
  import type { HTMLAnchorAttributes } from "svelte/elements";

  /** One declarative action in the canonical hero pair. */
  export interface HeroSectionCta {
    label: string;
    href: string;
    "data-track"?: string;
    "data-track-location"?: string;
    "data-track-label"?: string;
    target?: HTMLAnchorAttributes["target"];
    rel?: HTMLAnchorAttributes["rel"];
    onclick?: HTMLAnchorAttributes["onclick"];
  }
</script>

<script lang="ts">
 import type {HeroSectionContract} from "../core/contracts/herosection";
  import { Container, Eyebrow, Heading, Stack, Text } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import HeroCta from "./HeroCta.svelte";
  import { heroSection } from "./hero-section.variants";

  type HeadingLevel = 1 | 2 | 3 | 4 | 5 | 6;

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class">, keyof HeroSectionContract>, HeroSectionContract {
    /**
     * The primary call to action: label, destination and optional tracking, target, `rel` and click
     * handler, rendered as the first, primary-emphasis link.
     */
    affirmative: HeroSectionCta;
    /**
     * The secondary call to action, same shape as `affirmative`, rendered after it as a
     * ghost-emphasis link.
     */
    quiet: HeroSectionCta;
    /** Extra classes merged over the root `section`'s own. */
    class?: string;
  }

  const instanceId = $props.id();
  const headingId = `${instanceId}-headline`;
  const {
    eyebrow,
    headline,
    lede,
    affirmative,
    quiet,
    trustCaption,
    level = 1,
    size = "md",
    class: className,
    ...rest
  }: Props = $props();
  const styles = $derived(heroSection({ size }));
</script>

<section
  {...(rest as Record<string, unknown>)}
  data-hero-section
  data-size={size}
  aria-labelledby={headingId}
  class={styles.root({ class: className })}
>
  <Container>
    <Stack class={styles.content()}>
      <Eyebrow data-hero-section-eyebrow class={styles.eyebrow()}>{eyebrow}</Eyebrow>
      <Heading {level} role={size === "xs" ? "title" : "display"} id={headingId} data-hero-section-headline class={styles.headline()}>{headline}</Heading>
      <Text data-hero-section-lede ink="muted" class={styles.lede()}>{lede}</Text>
      <div data-hero-section-actions class={styles.actions()}>
        <HeroCta
          href={affirmative.href}
          variant="primary"
          data-hero-cta-variant="affirmative"
          data-track={affirmative["data-track"]}
          data-track-location={affirmative["data-track-location"]}
          data-track-label={affirmative["data-track-label"]}
          target={affirmative.target}
          rel={affirmative.rel}
          onclick={affirmative.onclick}
        >{affirmative.label}</HeroCta>
        <HeroCta
          href={quiet.href}
          variant="ghost"
          data-hero-cta-variant="quiet"
          data-track={quiet["data-track"]}
          data-track-location={quiet["data-track-location"]}
          data-track-label={quiet["data-track-label"]}
          target={quiet.target}
          rel={quiet.rel}
          onclick={quiet.onclick}
        >{quiet.label}</HeroCta>
      </div>
      <Text data-hero-section-trust role="caption" class={styles.trust()}>{trustCaption}</Text>
    </Stack>
  </Container>
</section>
