<!-- A caller-authored marketing announcement with one canonical dismissal path. -->
<script lang="ts">
 import type {BannerContract} from "../core/contracts/banner";
  import { Button, Card, Heading } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { banner, BANNER_DISMISS_SIZE, BANNER_TITLE_ROLE } from "./banner.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLDivElement>, "children" | "class" | "title">, keyof BannerContract>, BannerContract {
    /** Called after the Banner removes itself. */
    ondismiss?: () => void;
    /** Caller-owned links or controls associated with the announcement. */
    actions?: Snippet;
    /** Extra classes, merged onto the Card that is the Banner's root region. */
    class?: string;
    /** Body text under the title, in muted caption ink; omitted, no body area is rendered. */
    children?: Snippet;
  }

  const instanceId = $props.id();
  const headingId = `${instanceId}-title`;
  const {
    title,
    level = 2,
    dismissible = false,
    dismissLabel = `Dismiss ${title}`,
    size = "md",
    ondismiss,
    actions,
    class: className,
    children,
    ...rest
  }: Props = $props();

  const styles = $derived(banner({ size }));
  let visible = $state(true);

  function dismiss(): void {
    visible = false;
    ondismiss?.();
  }
</script>

{#if visible}
  <Card
    {...(rest as Record<string, unknown>)}
    data-banner
    data-size={size}
    role="region"
    aria-labelledby={headingId}
    padding="none"
    class={styles.root({ class: className })}
  >
    <div data-banner-layout class={styles.layout()}>
      <div data-banner-body class={styles.body()}>
        {#if level === "none"}
          <p id={headingId} data-banner-title class={styles.title()}>{title}</p>
        {:else}
          <Heading {level} role={BANNER_TITLE_ROLE[size]} id={headingId} data-banner-title class={styles.title()}>{title}</Heading>
        {/if}
        {#if children}<div data-banner-content class={styles.content()}>{@render children()}</div>{/if}
        {#if actions}
          <div data-banner-actions class={styles.actions()}>
            {@render actions()}
          </div>
        {/if}
      </div>
      {#if dismissible}
        <Button variant="ghost" size={BANNER_DISMISS_SIZE[size]} aria-label={dismissLabel} onclick={dismiss}>Dismiss</Button>
      {/if}
    </div>
  </Card>
{/if}
