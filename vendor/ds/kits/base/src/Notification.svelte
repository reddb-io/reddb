<!--
  Notification — transient feedback in one card: the title and an optional
  description make the announcement, with Alert's urgency and tone, and the
  dismiss Button sits beside them inside the card, outside the live region so
  it is never announced. The consumer owns placement and when to create it;
  this component owns the announcement and an explicit keyboard dismissal path.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import Button from "./Button.svelte";
  import { notification } from "./notification.variants";
  import { feedbackAnnouncement, feedbackTone } from "./core/feedback";
  import type { Tone } from "./tone";

  interface Props extends Omit<HTMLAttributes<HTMLDivElement>, "class" | "title"> {
    /** What the notification means, announced with Alert's canonical urgency. Defaults to `neutral`. */
    tone?: Tone;
    /** Required announcement text. */
    title: string;
    /** Optional caller-owned detail. */
    children?: Snippet;
    /** Accessible and visible label for the dismissal control. */
    dismissLabel?: string;
    /** Called after the notification removes itself. */
    ondismiss?: () => void;
    /** Extra classes merged over the notification root. */
    class?: string;
  }

  const {
    tone,
    title,
    children,
    dismissLabel = "Dismiss",
    ondismiss,
    class: className,
    ...rest
  }: Props = $props();

  let visible = $state(true);
  const resolvedTone = $derived<Tone>(feedbackTone(tone));
  const slots = $derived(notification({ tone: resolvedTone }));

  function dismiss(): void {
    visible = false;
    ondismiss?.();
  }
</script>

{#if visible}
  <div
    {...(rest as Record<string, unknown>)}
    data-notification
    data-tone={resolvedTone}
    class={slots.root({ class: className })}
  >
    <div role={feedbackAnnouncement(resolvedTone)} class={slots.copy()}>
      <p class={slots.title()}>{title}</p>
      {#if children}<div class={slots.description()}>{@render children()}</div>{/if}
    </div>
    <Button
      variant="ghost"
      size="sm"
      class={slots.dismiss()}
      aria-label={dismissLabel}
      onclick={dismiss}
    >{dismissLabel}</Button>
  </div>
{/if}
