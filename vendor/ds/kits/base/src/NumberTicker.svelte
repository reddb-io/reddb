<!--
  NumberTicker — a number inside a line of text: a row count, a response
  time, a size. Each new value is counted toward from the one on screen on the
  settle spring, keeping its speed when the value moves mid-count; calm or
  reduced motion shows it at once. The counting digits are paint only:
  assistive technology reads the final value, and the root is a <data>
  element carrying the machine value.
-->
<script lang="ts">
  import type { HTMLAttributes } from "svelte/elements";
  import type { NumberTickerContract } from "./core/contracts/numberticker";
  import { formatTickerValue } from "./core/number-ticker";
  import { valueTicker } from "./core/value-ticker";
  import { numberTicker } from "./number-ticker.variants";

  interface Props extends NumberTickerContract, Omit<HTMLAttributes<HTMLDataElement>, keyof NumberTickerContract | "class" | "children"> {
    /** Extra classes, merged over the root slot's own. */
    class?: string;
  }

  const { value, format = "count", family = "code", class: className, ...rest }: Props = $props();
  let painted = $state<number>();

  function count(node: HTMLElement, target: number) {
    const ticker = valueTicker(node, (next) => (painted = next));
    ticker.update(target);
    return {
      update: (next: number) => ticker.update(next),
      destroy: () => ticker.destroy(),
    };
  }
</script>

<data {...rest} value={String(value)} class={numberTicker({ family, class: className })} data-number-ticker={format}
  ><span aria-hidden="true" use:count={value}>{formatTickerValue(painted ?? value, format)}</span><span class="sr-only"
    >{formatTickerValue(value, format)}</span
  ></data
>
