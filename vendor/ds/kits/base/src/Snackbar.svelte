<script lang="ts">
  import type { Snippet } from "svelte";
  import Button from "./Button.svelte";
  import Icon from "./Icon.svelte";
  import { feedbackAnnouncement } from "./core/feedback";
  import { snackbarMotion, type SnackbarContract } from "./core/contracts/snackbar";
  import { snackbar, snackbarMarks, snackbarPrimaryEye } from "./snackbar.variants";

  interface Props extends SnackbarContract {
    /** Decorative content before the message. Defaults to the tone mark. */
    leading?: Snippet;
    /** Decorative content inside the circular action. Requires a named action and takes precedence over its icon. */
    actionVisual?: Snippet;
  }
  const { message, tone = "neutral", presentation = "discreet", visible = true, position, motion = "auto", action, leading, actionVisual }: Props = $props();
  const graphical = $derived(Boolean(actionVisual) || Boolean(action?.icon));
  const slots = $derived(snackbar({ tone, presentation, visible, position, motion: snackbarMotion(position, motion), eye: graphical }));
</script>

<span class="sr-only" role={feedbackAnnouncement(tone)}>{visible ? message : ""}</span>
<div data-snackbar data-tone={tone} data-presentation={presentation} inert={!visible} class={slots.root()}>
  <span aria-hidden="true" class={slots.mark()}>
    {#if leading}<span class={slots.visual()}>{@render leading()}</span>{:else}<Icon icon={snackbarMarks[tone]} size="xs" />{/if}
  </span>
  <span aria-hidden="true" class={slots.message()}>{message}</span>
  {#if action}
    <Button size="sm" variant={action.variant ?? "secondary"} aria-label={action.label} title={graphical ? action.label : undefined}
      class={slots.action({ class: graphical && action.variant === "primary" ? snackbarPrimaryEye : undefined })} onclick={action.onaction}>
      {#if actionVisual}<span aria-hidden="true" class={slots.visual()}>{@render actionVisual()}</span>
      {:else if action.icon}<Icon icon={action.icon} size="md" aria-hidden="true" />{:else}{action.label}{/if}
    </Button>
  {/if}
</div>
