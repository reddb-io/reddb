<!--
  ToolActivity — what an agent did on a turn: a caller-localised summary that
  discloses its steps (ADR 0059). Composes the canonical Disclosure.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import { Disclosure } from "@reddb-io/design-system/base";
  import { TOOL_STEP_STATUS_LABELS, toolActivityState, type ToolActivityContract, type ToolStep } from "../core/contracts/toolactivity";
  import { toolActivity } from "./tool-activity.variants";

  interface Props extends ToolActivityContract {
    /** Called when the steps are shown or hidden. */
    onopenchange?: (open: boolean) => void;
    /** Optional caller-owned detail under a step (its output or diff). */
    detail?: Snippet<[ToolStep]>;
    /** Extra classes merged over the root. */
    class?: string;
  }

  let { summary, steps, open = $bindable(), statusLabels, onopenchange, detail, class: className }: Props = $props();
  const styles = $derived(toolActivity());
  const labels = $derived({ ...TOOL_STEP_STATUS_LABELS, ...statusLabels });
  const state = $derived(toolActivityState(steps));
</script>

<div data-tool-activity data-state={state} class={styles.root({ class: className })} aria-busy={state === "running" ? "true" : undefined}>
  <!-- An unset `open` reaches Disclosure as closed: Svelte refuses to bind
       `undefined` into a prop with a default, and React leaves it uncontrolled. -->
  <Disclosure label={summary} bind:open={() => open ?? false, (next) => (open = next)} onopenchange={(next) => onopenchange?.(next)}>
    <ol class={styles.steps()}>
      {#each steps as step (step.id)}
        <li data-tool-step={step.id} data-status={step.status} class={styles.item()}>
          <div class={styles.step()}>
            {#if step.kind}<span class={styles.kind()}>{step.kind}</span>{/if}
            <span class={styles.label()}>{step.label}</span>
            <span class={toolActivity({ state: step.status }).status()}>{labels[step.status]}</span>
          </div>
          {#if detail}<div data-tool-step-detail class={styles.detail()}>{@render detail(step)}</div>{/if}
        </li>
      {/each}
    </ol>
  </Disclosure>
</div>
