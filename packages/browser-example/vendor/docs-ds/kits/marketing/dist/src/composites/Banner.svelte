<!-- A caller-authored marketing announcement with one canonical dismissal path. -->
<script lang="ts">
 import type {BannerContract} from "../core/contracts/banner";
  import { Button, Card, Heading, Stack } from "@reddb-io/design-system/base";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";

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
    ondismiss,
    actions,
    class: className,
    children,
    ...rest
  }: Props = $props();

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
    role="region"
    aria-labelledby={headingId}
    padding="sm"
    class={`w-full ${className ?? ""}`}
  >
    <div class="flex items-start gap-[var(--reddb-spatial-gap-md)]">
      <Stack gap="sm" class="min-w-0 flex-1">
        {#if level === "none"}
          <p id={headingId} class="m-0 text-heading text-foreground">{title}</p>
        {:else}
          <Heading {level} role="heading" id={headingId} class="m-0">{title}</Heading>
        {/if}
        {#if children}<div data-banner-content class="text-caption text-ink-muted">{@render children()}</div>{/if}
        {#if actions}
          <div data-banner-actions class="flex flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]">
            {@render actions()}
          </div>
        {/if}
      </Stack>
      {#if dismissible}
        <Button variant="ghost" size="sm" aria-label={dismissLabel} onclick={dismiss}>Dismiss</Button>
      {/if}
    </div>
  </Card>
{/if}
