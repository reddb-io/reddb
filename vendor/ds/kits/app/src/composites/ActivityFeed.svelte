<!-- Application activity expressed through the canonical ordered Timeline. -->
<script module lang="ts">
  import type { TimelineItem } from "@reddb-io/design-system/base";

  export type ActivityFeedItem = TimelineItem;
</script>

<script lang="ts">
  import type { ActivityFeedContract } from "../core/contracts/activityfeed";
  import { Alert, Button, LoadingIndicator, ContentState, Timeline, collectionView } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import { activityFeed } from "./activity-feed.variants";

  interface Props extends ActivityFeedContract, Omit<HTMLAttributes<HTMLOListElement>, keyof ActivityFeedContract | "class"> {
    /** Called when the person retries after a failed load. */
    onretry?: () => void;
    /** Extra classes, merged over the root slot's own, onto the Timeline list (or onto the loading, empty or error state that replaces it). */
    class?: string;
  }

  let { items, label = "Activity feed", state: collectionState, errorMessage = "Could not load activity.",
    retryLabel = "Retry", refreshingLabel = "Refreshing", loadingRows = 5, onretry, class: className, "aria-busy": ariaBusy, ...rest }: Props = $props();
  const styles = $derived(activityFeed());
  // Only the feed itself follows the state (ADR 0056).
  const view = $derived(collectionView(collectionState, items.length));
</script>

{#if view.stale}
  <Alert tone="danger" class="mb-[var(--reddb-spatial-gap-md)]">
    {errorMessage}
    {#if onretry}
      <div class="mt-[var(--reddb-spatial-gap-sm)]"><Button size="sm" variant="secondary" onclick={onretry}>{retryLabel}</Button></div>
    {/if}
  </Alert>
{:else if view.busy && !view.placeholder}
  <LoadingIndicator size="sm" class="mb-[var(--reddb-spatial-gap-md)]" label={refreshingLabel} />
{/if}
{#if view.placeholder}
  <ContentState state={view.placeholder} {label} emptyTitle="No activity" {errorMessage} {retryLabel} {onretry} shape="list" rows={loadingRows} data-activity-feed-state={view.placeholder} class={className}>
    <span></span>
  </ContentState>
{:else}
  <Timeline
    {...rest}
    {items}
    {label}
    aria-busy={view.busy ? "true" : ariaBusy}
    data-activity-feed
    data-state={collectionState ?? "ready"}
    class={styles.root({ class: className })}
  />
{/if}
