<!--
  UsageMeter — how much of a limit is used: a context window, a token or
  spend budget (ADR 0059). Composes the canonical Meter; the tone turns
  warning and danger at the caller's thresholds, and the reading is text.
-->
<script lang="ts">
  import { Meter } from "@reddb-io/design-system/base";
  import { usageTone, type UsageMeterContract } from "../core/contracts/usagemeter";
  import { usageMeter } from "./usage-meter.variants";

  interface Props extends UsageMeterContract {
    /** Extra classes merged over the root. */
    class?: string;
  }

  const { label, used, limit, unit, segments = [], thresholds, format, class: className }: Props = $props();
  const styles = $derived(usageMeter());
  const amount = $derived(format ?? ((value: number) => new Intl.NumberFormat().format(value)));
  const tone = $derived(usageTone(used, limit, thresholds));
</script>

<div data-usage-meter data-tone={tone} class={styles.root({ class: className })}>
  <Meter {label} value={Math.min(used, limit)} min={0} max={limit} {tone} formatValue={() => `${amount(used)} / ${amount(limit)} ${unit}`} />
  {#if segments.length > 0}
    <ul class={styles.segments()} aria-label={`${label} breakdown`}>
      {#each segments as segment (segment.id)}
        <li class={styles.segment()}><span>{segment.label}</span><span class={styles.amount()}>{amount(segment.value)} {unit}</span></li>
      {/each}
    </ul>
  {/if}
</div>
