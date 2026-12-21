<!-- A reusable section relationship; every word and action remains caller-owned. -->
<script lang="ts">
 import type {ContentSectionContract} from "../core/contracts/contentsection";
  import {
    Container,
    Eyebrow,
    Heading,
    Stack,
    Text,
    type SectionHeadingLevel,
  } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { contentSection } from "./content-section.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class" | "title">, keyof ContentSectionContract>, ContentSectionContract {
    /** Section body, rendered below the heading group; omitted, no body area is rendered. */
    children?: Snippet;
    /**
     * Caller-owned links or buttons in a wrapping row after the body; omitted, no actions area is
     * rendered.
     */
    actions?: Snippet;
    /** Extra classes, merged over the root section's own. */
    class?: string;
  }

  const instanceId = $props.id();
  const headingId = `${instanceId}-title`;
  const {
    title,
    description,
    eyebrow,
    level = 2,
    size = "md",
    children,
    actions,
    class: className,
    ...rest
  }: Props = $props();
  const styles = $derived(contentSection({ size }));
</script>

<section
  {...(rest as Record<string, unknown>)}
  data-content-section
  data-size={size}
  aria-labelledby={headingId}
  class={styles.root({ class: className })}
>
  <Container class={styles.container()}>
    <Stack class={styles.content()}>
      <!-- The heading group: eyebrow, title role and description, a layout
           step apart. -->
      <div data-content-section-heading class={styles.heading()}>
        {#if eyebrow}<Eyebrow data-content-section-eyebrow class={styles.eyebrow()}>{eyebrow}</Eyebrow>{/if}
        <Heading {level} role={size === "xs" ? "heading" : size === "lg" ? "display" : "title"} id={headingId} data-content-section-title class={styles.title()}>{title}</Heading>
        {#if description}
          <Text data-content-section-description ink="muted" class={styles.description()}>{description}</Text>
        {/if}
      </div>
      {#if children}
        <div data-content-section-body class={styles.body()}>{@render children()}</div>
      {/if}
      {#if actions}
        <div data-content-section-actions class={styles.actions()}>{@render actions()}</div>
      {/if}
    </Stack>
  </Container>
</section>
