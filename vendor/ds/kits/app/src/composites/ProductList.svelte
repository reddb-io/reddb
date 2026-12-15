<!-- A named product collection composed from canonical GridList and Card surfaces. -->
<script lang="ts">
  import type { ProductListContract } from "../core/contracts/productlist";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { Alert, Button, LoadingIndicator, ContentState, collectionView, Card, GridList, Heading, Link, type GridListColumn } from "@reddb-io/design-system/base";
  import type { ProductListItem } from "./product-list.behavior";
  import { productList } from "./product-list.variants";

  interface Props extends ProductListContract, Omit<HTMLAttributes<HTMLUListElement>, keyof ProductListContract | "children" | "class"> {
    /** Called when a failed load or refresh is retried. */
    onretry?: () => void;
    /** Caller-owned product entries with native content snippets. */
    items: readonly ProductListItem[];
    /** Caller-owned empty state, rendered as the collection's only item. */
    empty?: Snippet;
    /** Extra classes, merged over the root slot's own, onto the GridList. */
    class?: string;
  }

  const instanceId = $props.id();
  const {
    label,
    items,
    columns = 2,
    empty,
    headingLevel = 3,
    state: collectionState,
    errorMessage = "Could not load products.",
    refreshingLabel = "Refreshing",
    retryLabel = "Retry",
    loadingRows = 5,
    onretry,
    class: className,
    ...rest
  }: Props = $props();
  const slots = $derived(productList({ columns }));
  const view = $derived(collectionView(collectionState, items.length));
</script>

{#if view.placeholder && view.placeholder !== "empty"}
  <ContentState state={view.placeholder} {label} {errorMessage} {retryLabel} {onretry}
    shape="list" rows={loadingRows} class={className}>
    <span></span>
  </ContentState>
{:else}
  {#if view.stale}
    <Alert tone="danger" class="mb-[var(--reddb-spatial-gap-md)]">
      {errorMessage}
      {#if onretry}
        <div class="mt-[var(--reddb-spatial-gap-sm)]"><Button size="sm" variant="secondary" onclick={onretry}>{retryLabel}</Button></div>
      {/if}
    </Alert>
  {:else if view.busy}
    <LoadingIndicator size="sm" class="mb-[var(--reddb-spatial-gap-md)]" label={refreshingLabel} />
  {/if}
  <GridList
    {...(rest as Record<string, unknown>)}
    data-product-list
    data-collection-state={view.placeholder ?? collectionState ?? "ready"}
    aria-busy={view.busy || rest["aria-busy"]}
    aria-label={label}
    {columns}
    gap="md"
    class={slots.root({ class: className })}
  >
    {#each view.placeholder === "empty" ? [] : items as item, index (item.id)}
      {@const titleId = `${instanceId}-product-${index}-name`}
      <li class={slots.item()}>
        <Card
          data-product-list-item
          role="article"
          aria-labelledby={titleId}
          padding="sm"
          footer={item.actions}
          class={slots.card()}
        >
          {#snippet header()}
            <div class={slots.identity()}>
              <Heading level={headingLevel} role="heading" id={titleId} data-product-list-name class={slots.name()}>
                {#if item.href}<Link href={item.href}>{item.name}</Link>{:else}{item.name}{/if}
              </Heading>
              {#if item.price}<p data-product-list-price class={slots.price()}>{item.price}</p>{/if}
            </div>
          {/snippet}

          {#if item.media}
            <div data-product-list-media class={slots.media()}>{@render item.media()}</div>
          {/if}
          {#if item.description}
            <p data-product-list-description class={slots.description()}>{item.description}</p>
          {/if}

        </Card>
      </li>
    {:else}
      <li data-product-list-empty class={slots.empty()}>
        {#if empty}{@render empty()}{:else}No products available.{/if}
      </li>
    {/each}
  </GridList>
{/if}
