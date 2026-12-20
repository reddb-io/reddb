<script lang="ts">
  import type { HTMLAttributes } from "svelte/elements";
  import { loadingSpinner, type LoadingSpinnerVariants } from "../loading-spinner.variants";

  // LoadingIndicator's `spinner` variant without the other shapes: a Card's
  // `busy` draws this so it carries no field, beats or value ticker. Same
  // classes, same markup, same announcement (test/loading-spinner.test.ts).
  interface Props extends Omit<HTMLAttributes<HTMLDivElement>, "class"> {
    label: string;
    size?: LoadingSpinnerVariants["size"];
    labelHidden?: boolean;
    class?: string;
  }
  const { label, size = "md", labelHidden = false, class: className, ...rest }: Props = $props();
  const slots = $derived(loadingSpinner({ size, labelHidden }));
</script>

<div {...(rest as Record<string, unknown>)} data-loading-indicator class={slots.root({ class: className })} role="status" aria-live="polite" aria-busy={true}>
  <svg class={slots.spinner()} viewBox="0 0 24 24" aria-hidden="true" data-loading-variant="spinner">
    <circle class={slots.track()} cx="12" cy="12" r="9" stroke-width="3" />
    <path class={slots.head()} d="M21 12a9 9 0 0 0-9-9" stroke-width="3" stroke-linecap="round" />
  </svg>
  <span class={slots.label()}>{label}</span>
</div>
