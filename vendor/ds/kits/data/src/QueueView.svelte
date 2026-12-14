<script module lang="ts">
  export type { QueueSlot } from "./core/contracts/queueview";
</script>

<script lang="ts">
  import { Alert, Button, ContentState, LoadingIndicator, StatusIndicator, collectionView, quietControl } from "@reddb-io/design-system/base";
  import { uniqueEntities } from "./operational";
  import { operationalView } from "./operational.variants";
  import type { QueueViewContract } from "./core/contracts/queueview";
  interface Props extends QueueViewContract {
    /** Called when the person retries after a failed load. */
    onretry?: () => void;
    /** Additional root classes. */
    class?: string;
  }
  let {
    label,
    slots,
    selected = null,
    interactive = false,
    onselectedchange,
    emptyLabel = "Empty slot",
    state: collectionState,
    errorMessage = "Could not load the queue.",
    retryLabel = "Retry",
    loadingRows = 5,
    onretry,
    class: className,
  }: Props = $props();
  const visual = operationalView();
  // The title stays; only the slots follow the state (ADR 0056).
  const view = $derived(collectionView(collectionState, slots.length));
</script>

<section
  data-queue-view
  data-state={collectionState ?? "ready"}
  aria-busy={view.busy ? "true" : undefined}
  aria-label={label}
  class={visual.root({ class: className })}
>
  <p class={visual.title()}>{label}</p>
  {#if collectionState === "refreshing" && !view.placeholder}<LoadingIndicator size="sm" label="Refreshing" />{/if}
  {#if view.stale}<Alert tone="danger">{errorMessage}{#if onretry} <Button size="sm" variant="secondary" onclick={onretry}>{retryLabel}</Button>{/if}</Alert>{/if}
  {#if view.placeholder}
    <ContentState state={view.placeholder} {label} emptyTitle="No slots" {errorMessage} {retryLabel} {onretry} shape="list" rows={loadingRows}>
      <span></span>
    </ContentState>
  {:else}
  <ol class={visual.queue()}>
    {#each uniqueEntities(slots, "QueueView") as slot (slot.id)}<li
        class={visual.queueSlot()}
        data-slot-id={slot.id}
      >
        {#if interactive && slot.item}<button
            type="button"
            class={quietControl({
              class: [
                visual.cell(),
                "w-full",
                selected === slot.item.id ? visual.selected() : "",
              ].join(" "),
            })}
            aria-pressed={selected === slot.item.id}
            disabled={slot.item.disabled}
            onclick={() => onselectedchange?.(slot.item!.id)}
            ><span class={visual.text()}>{slot.label}</span><span
              class={visual.title()}>{slot.item.label}</span
            ><StatusIndicator
              label={slot.item.state}
              tone={slot.item.tone}
            /></button
          >{:else}<div class={visual.cell()}>
            <span class={visual.text()}>{slot.label}</span><span
              class={visual.title()}>{slot.item?.label ?? emptyLabel}</span
            >{#if slot.item}<StatusIndicator
                label={slot.item.state}
                tone={slot.item.tone}
              />{/if}
          </div>{/if}
      </li>{/each}
  </ol>
  {/if}
</section>
