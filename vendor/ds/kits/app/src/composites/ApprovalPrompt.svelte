<!--
  ApprovalPrompt — an agent asks before it acts (ADR 0059). A non-modal
  region: it is announced when it arrives and never takes focus, so the
  person decides when to answer.
-->
<script lang="ts">
  import type { Snippet } from "svelte";
  import { Button } from "@reddb-io/design-system/base";
  import type { ApprovalPromptContract } from "../core/contracts/approvalprompt";
  import { approvalPrompt } from "./approval-prompt.variants";

  interface Props extends ApprovalPromptContract {
    /** Called with the chosen decision's value. */
    ondecide?: (value: string) => void;
    /** Optional caller-owned preview of what would run: a command, a diff. */
    request?: Snippet;
    /** Extra classes merged over the root. */
    class?: string;
  }

  const { title, description, decisions, pending = false, ondecide, request, class: className }: Props = $props();
  const styles = $derived(approvalPrompt());
  let announcement = $state("");
  $effect(() => { announcement = `Approval needed: ${title}`; });
</script>

<section data-approval-prompt aria-label={title} aria-busy={pending ? "true" : undefined} class={styles.root({ class: className })}>
  <p class={styles.title()}>{title}</p>
  {#if description}<p class={styles.description()}>{description}</p>{/if}
  {#if request}<div class={styles.request()}>{@render request()}</div>{/if}
  <div class={styles.decisions()}>
    {#each decisions as decision (decision.value)}
      <Button size="sm" variant={decision.primary ? "primary" : "secondary"} tone={decision.tone} disabled={pending} onclick={() => ondecide?.(decision.value)}>{decision.label}</Button>
    {/each}
  </div>
  <span role="status" class={styles.announcement()}>{announcement}</span>
</section>
