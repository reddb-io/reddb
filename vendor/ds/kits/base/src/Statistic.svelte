<script lang="ts">
  import type { HTMLAttributes } from "svelte/elements";
  import DescriptionList from "./DescriptionList.svelte";
  import { statistic } from "./statistic.variants";

  import { valuePresentation } from "./core/operational-motion";
  import { tickerDecimals, valueTicker } from "./core/value-ticker";
  import { formatStatisticValue } from "./core/number-ticker";
  interface Props extends Omit<HTMLAttributes<HTMLDListElement>, "class"> {
    /** Caller-owned name for the measured value. */
    label: string;
    /** Machine-readable scalar; formatting changes only its visible form. */
    value: number | string;
    /**
     * Formats `value` for the visible reading; the machine-readable `data` value is unchanged.
     * Defaults to grouping a number's digits ("1,200") and writing anything else as is.
     */
    formatValue?: (value: number | string) => string;
    /** Optional supporting text shown beside the value, such as a period or comparison. */
    description?: string;
    /** Brief paint-only feedback on value changes; semantic readings update immediately. */
    animate?: boolean;
    /**
     * Count a numeric value toward each new reading instead of jumping, keeping
     * its speed when the target moves mid-count. Paint only: assistive tech reads
     * the final value, and calm or reduced motion shows it at once.
     */
    count?: boolean;
    /** Extra classes, merged over the root slot's own. */
    class?: string;
  }

  let {
    label,
    value,
    formatValue = formatStatisticValue,
    description,
    animate = false,
    count = false,
    class: className,
    ...rest
  }: Props = $props();
  const slots = $derived(statistic());
  const formatted = $derived(formatValue(value));
  const counting = $derived(count && typeof value === "number");
  let shown = $state<number>();
  const ticking = $derived.by(() => {
    if (typeof value !== "number" || shown === undefined) return formatted;
    return formatValue(Number(shown.toFixed(tickerDecimals(value))));
  });
  function ticker(node: HTMLElement, target: number | string) {
    const t = valueTicker(node, (next) => (shown = next));
    if (typeof target === "number") t.update(target);
    return {
      update(next: number | string) {
        if (typeof next === "number") t.update(next);
      },
      destroy() {
        t.destroy();
      },
    };
  }
  function feedback(
    node: HTMLDataElement,
    initial: { value: number | string; enabled: boolean },
  ) {
    const p = valuePresentation(node);
    p.update(initial.value, initial.enabled);
    return {
      update(next: { value: number | string; enabled: boolean }) {
        p.update(next.value, next.enabled);
      },
      destroy() {
        p.destroy();
      },
    };
  }
</script>

{#snippet detail()}
  <span class={slots.detail()}>
    <data
      use:feedback={{ value, enabled: animate }}
      data-statistic-value
      value={String(value)}
      class={slots.value()}
      >{#if counting}<span use:ticker={value} aria-hidden="true" data-statistic-ticker
          >{ticking}</span
        ><span class="sr-only">{formatted}</span>{:else}{formatted}{/if}</data
    >
    {#if description !== undefined}
      <span data-statistic-description class={slots.description()}
        >{description}</span
      >
    {/if}
  </span>
{/snippet}

<DescriptionList
  {...rest as Record<string, unknown>}
  data-statistic
  items={[{ term: label, detail }]}
  class={slots.root({ class: className })}
/>
