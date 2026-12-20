<!-- A perceivable separator whose direction is semantic as well as visual. -->
<script lang="ts">
  import type { HTMLAttributes } from "svelte/elements";
  import { divider, type DividerOrientation } from "./divider.variants";

  interface Props extends Omit<HTMLAttributes<HTMLDivElement>, "class" | "role" | "children"> {
    /** Direction of both the separator semantics and its painted rule. */
    orientation?: DividerOrientation;
    /** Caption drawn between two rules and announced as the separator's name. Horizontal only: a vertical rule draws no label. */
    label?: string;
    /** Extra classes merged onto the canonical rule. */
    class?: string;
  }

  const { orientation = "horizontal", label, class: className, ...rest }: Props = $props();
  const labelled = $derived(Boolean(label) && orientation === "horizontal");
  const slots = $derived(divider({ orientation, labelled }));
</script>

<div
  {...(rest as Record<string, unknown>)}
  data-divider
  role="separator"
  aria-orientation={orientation}
  aria-label={labelled ? label : undefined}
  class={slots.root({ class: className })}
>
  {#if labelled}
    <span class={slots.rule()} aria-hidden="true"></span>
    <span data-divider-label class={slots.label()} aria-hidden="true">{label}</span>
    <span class={slots.rule()} aria-hidden="true"></span>
  {/if}
</div>
