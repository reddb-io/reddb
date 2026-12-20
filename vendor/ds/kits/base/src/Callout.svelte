<script lang="ts">
  import type { Snippet } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { callout, calloutHeading } from "./editorial.variants";
  import { type CalloutContract, CALLOUT_LABELS } from "./core/contracts/editorial";
  import Disclosure from "./Disclosure.svelte";
  import Icon from "./Icon.svelte";

  interface Props extends CalloutContract, Omit<HTMLAttributes<HTMLElement>, "class" | "title" | "children"> {
    /** Document content, shown while expanded. */
    children: Snippet;
    /** Additional classes for the root. */
    class?: string;
    /** Called after the reader toggles the note. */
    onopenchange?: (open: boolean) => void;
  }

  let { tone = "neutral", title, icon = true, filled = true, rule = true, collapsible = false, open = $bindable(false), onopenchange, class: extra, children, ...rest }: Props = $props();
  const label = $derived(title?.trim() || CALLOUT_LABELS[tone].title);
  const s = $derived(callout({ tone, filled, rule }));
</script>

{#snippet body()}<div class={s.content()}>{@render children()}</div>{/snippet}

<aside {...rest} data-callout={tone} class={s.root({ class: extra })}>
  <div class="flex min-w-0 items-start gap-[var(--reddb-spatial-gap-md)]">
    {#if icon}<span aria-hidden="true" class={calloutHeading({ tone, class: collapsible ? "min-h-[var(--reddb-spatial-control-height-sm)]" : "min-h-lh" })}><Icon icon={CALLOUT_LABELS[tone].icon} size="text" /></span>{/if}
    <div class="min-w-0 flex-1">
      {#if collapsible}
        <Disclosure {label} bind:open {onopenchange} class={s.disclosure()} triggerClass={s.trigger()} contentClass={s.panel()}>
          {@render body()}
        </Disclosure>
      {:else}
        <div class={calloutHeading({ tone })}>{label}</div>
        {@render body()}
      {/if}
    </div>
  </div>
</aside>
