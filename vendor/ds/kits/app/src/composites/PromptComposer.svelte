<!--
  PromptComposer — the field a person writes a prompt in, with the settings
  that shape the request and one send action that becomes Stop while the
  reply streams (ADR 0059). The caller owns the request: submitting,
  streaming and cancelling are reported, never performed.
-->
<script lang="ts">
  import { untrack } from "svelte";
  import type { HTMLFormAttributes } from "svelte/elements";
  import { Button, Select, Textarea } from "@reddb-io/design-system/base";
  import { shouldSubmitPrompt, type PromptComposerContract } from "../core/contracts/promptcomposer";
  import { promptComposer } from "./prompt-composer.variants";

  interface Props extends PromptComposerContract, Omit<HTMLFormAttributes, keyof PromptComposerContract | "class" | "onsubmit"> {
    /** Called with the new text on every keystroke. */
    onvaluechange?: (value: string) => void;
    /** Called with the prompt when the person sends it (Enter, or the send action). */
    onsendrequest?: (value: string) => void;
    /** Called when the person stops a streaming reply. */
    onstoprequest?: () => void;
    /** Called when a setting changes, with the selector's id and its new value. */
    onselectorchange?: (id: string, value: string) => void;
    /** Extra classes merged over the composer's root. */
    class?: string;
  }

  let {
    label,
    value = $bindable(),
    defaultValue = "",
    placeholder,
    status = "idle",
    selectors = [],
    maxRows = 8,
    disabled = false,
    submitLabel = "Send",
    stopLabel = "Stop",
    onvaluechange,
    onsendrequest,
    onstoprequest,
    onselectorchange,
    class: className,
    ...rest
  }: Props = $props();

  const styles = $derived(promptComposer());
  // The field's text: the caller's value when given, else local state.
  let local = $state(untrack(() => defaultValue));
  const text = $derived(value ?? local);
  const empty = $derived(!text.trim());

  function change(next: string): void {
    local = next;
    value = next;
    onvaluechange?.(next);
  }

  function submit(): void {
    if (disabled || status !== "idle" || empty) return;
    onsendrequest?.(text);
  }

  function keydown(event: KeyboardEvent): void {
    if (!shouldSubmitPrompt(event)) return;
    event.preventDefault();
    submit();
  }
</script>

<form
  {...rest}
  data-prompt-composer
  data-status={status}
  class={styles.root({ class: className })}
  onsubmit={(event) => { event.preventDefault(); submit(); }}
>
  <Textarea
    aria-label={label}
    value={text}
    {placeholder}
    {disabled}
    rows={1}
    style={`max-height: calc(${maxRows}lh + 2 * var(--reddb-spatial-inset-sm))`}
    class={styles.field()}
    onkeydown={keydown}
    onvaluechange={change}
  />
  <div class={styles.footer()}>
    {#if selectors.length > 0}
      <div class={styles.selectors()} data-prompt-composer-selectors>
        {#each selectors as selector (selector.id)}
          <Select aria-label={selector.label} value={selector.value} options={selector.options} {disabled} onvaluechange={(next) => onselectorchange?.(selector.id, next)} />
        {/each}
      </div>
    {/if}
    {#if status === "streaming"}
      <Button type="button" variant="secondary" class={styles.send()} onclick={() => onstoprequest?.()}>{stopLabel}</Button>
    {:else}
      <Button type="submit" variant="primary" class={styles.send()} disabled={disabled || status === "submitting" || empty} loading={status === "submitting"}>{submitLabel}</Button>
    {/if}
  </div>
</form>
