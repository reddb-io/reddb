<script lang="ts">
  import TaskCard from "./TaskCard.svelte";
  import type { TaskListContract } from "../core/contracts/tasklist";
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { Alert, Button, LoadingIndicator, ContentState, collectionView, EmptyState } from "@reddb-io/design-system/base";
  import { validateTasks, type TaskListItem } from "./task-list.behavior";
  import { taskList } from "./task-list.variants";

  interface Props
    extends
      TaskListContract,
      Omit<
        HTMLAttributes<HTMLDivElement>,
        keyof TaskListContract | "class" | "children"
      > {
    /** Called when a failed load or refresh is retried. */
    onretry?: () => void;
    /** Caller-owned controls per task; receives the current item and never assumes an execution API. */
    actions?: Snippet<[TaskListItem]>;
    /** Optional custom empty content, replacing the canonical empty state. */
    empty?: Snippet;
    /** Extra classes on the root. */
    class?: string;
  }
  let {
    label,
    items,
    actions,
    empty,
    emptyLabel = "No tasks",
    emptyDescription,
    state: collectionState,
    errorMessage = "Could not load tasks.",
    refreshingLabel = "Refreshing",
    retryLabel = "Retry",
    loadingRows = 5,
    onretry,
    class: className,
    ...rest
  }: Props = $props();
  const tasks = $derived(validateTasks(items));
  const slots = taskList();
  const view = $derived(collectionView(collectionState, items.length));
</script>

{#snippet defaultEmpty()}
  <EmptyState title={emptyLabel} description={emptyDescription} size="sm" />
{/snippet}

<div {...rest} data-task-list data-collection-state={view.placeholder ?? collectionState ?? "ready"} class={slots.root({ class: className })}>
  {#if view.placeholder}
    <ContentState state={view.placeholder} {label} emptyTitle={emptyLabel} empty={empty ?? defaultEmpty}
      {errorMessage} {retryLabel} {onretry} shape="list" rows={loadingRows}>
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
    <ul aria-label={label} aria-busy={view.busy || undefined} class={slots.list()}>
      {#each tasks as item (item.id)}
        <li data-task-id={item.id} data-state={item.state} class={slots.item()}>
          <TaskCard {item} surface={false} {actions} />
        </li>
      {/each}
    </ul>
  {/if}
</div>
