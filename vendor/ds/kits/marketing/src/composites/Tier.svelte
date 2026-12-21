<script module lang="ts">
  import type { HTMLAnchorAttributes } from "svelte/elements";

  /** Caller-owned conversion action for one pricing tier. */
  export interface TierCta {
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
 import type {TierContract} from "../core/contracts/tier";
  import { Heading, Stack, type SectionHeadingLevel } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import HeroCta from "./HeroCta.svelte";
  import { tier } from "./tier.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class">, keyof TierContract>, TierContract {
    /**
     * The tier's conversion action: label, destination and optional tracking, target, `rel` and
     * click handler; primary when `featured`, secondary otherwise.
     */
    cta: TierCta;
    /** Extra classes merged over the root `article`'s own. */
    class?: string;
  }

  const {
    eyebrow,
    name,
    price,
    features,
    cta,
    footnote,
    featured = false,
    level = 3,
    class: className,
    ...rest
  }: Props = $props();
  const instanceId = $props.id();
  const headingId = `${instanceId}-name`;
  const styles = $derived(tier({ featured }));
</script>

<article
  {...(rest as Record<string, unknown>)}
  data-tier
  data-featured={featured || undefined}
  aria-labelledby={headingId}
  class={styles.root({ class: className })}
>
  <Stack gap="sm">
    <p data-tier-eyebrow class={styles.eyebrow()}>{eyebrow}</p>
    <Heading {level} role="heading" id={headingId} data-tier-name class={styles.name()}>{name}</Heading>
    <p data-tier-price class={styles.price()}>{price}</p>
  </Stack>
  <ul data-tier-features class={styles.features()}>
    {#each features as feature}
      <li>{feature}</li>
    {/each}
  </ul>
  <div class={styles.action()}>
    <HeroCta
      href={cta.href}
      variant={featured ? "primary" : "secondary"}
      block
      data-tier-cta
      data-track={cta["data-track"]}
      data-track-location={cta["data-track-location"]}
      data-track-label={cta["data-track-label"]}
      target={cta.target}
      rel={cta.rel}
      onclick={cta.onclick}
    >{cta.label}</HeroCta>
  </div>
  <p data-tier-footnote class={styles.footnote()}>{footnote}</p>
</article>
