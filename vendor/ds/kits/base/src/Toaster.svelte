<!--
  Toaster — the one region where transient Notifications appear (ADR 0056).
  The caller creates a queue once (`createToastQueue`) and pushes toasts to
  it; this component shows the queue's toasts, announces each with the
  urgency of its tone, keeps them reachable inside an open modal, and pauses
  their timers while a person reads or acts.
-->
<script lang="ts">
  import Button from "./Button.svelte";
  import Notification from "./Notification.svelte";
  import { toaster } from "./toaster.variants";
  import { toastRole, type Toast } from "./core/toast-queue";
  import { connectToaster } from "./core/toaster-dom";
  import type { ToasterContract } from "./core/contracts/toaster";

  interface Props extends ToasterContract {
    /** Extra classes merged over the region. */
    class?: string;
  }

  const { queue, label = "Notifications", position = "bottom-end", dismissLabel = "Dismiss", class: className }: Props = $props();

  let shown = $state<readonly Toast[]>([]);
  let region = $state<HTMLElement>();
  const slots = $derived(toaster({ position }));

  $effect(() => queue.subscribe((next) => (shown = next)));
  $effect(() => {
    if (!region) return;
    return connectToaster(region, () => queue.pause(), () => queue.resume());
  });

  function act(toast: Toast): void {
    toast.action?.onaction();
    queue.dismiss(toast.id);
  }
</script>

<section bind:this={region} aria-label={label} data-toaster class={slots.region({ class: className })}>
  <ol class={slots.list()}>
    {#each shown as toast (toast.id)}
      <li class={slots.item()} data-toast={toast.id} role={toastRole(toast.tone)}>
        <Notification tone={toast.tone} title={toast.title} {dismissLabel} ondismiss={() => queue.dismiss(toast.id)}>
          {#if toast.description}<p class={slots.detail()}>{toast.description}</p>{/if}
          {#if toast.action}
            <Button size="sm" variant="secondary" class={slots.action()} onclick={() => act(toast)}>{toast.action.label}</Button>
          {/if}
        </Notification>
      </li>
    {/each}
  </ol>
</section>
