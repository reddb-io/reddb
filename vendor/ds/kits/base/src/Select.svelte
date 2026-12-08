<!--
  The native control owns values, validation and form submission.
  The shared searchable picker provides the interactive interface after hydration.
-->
<script module lang="ts">
  export type { SelectOption } from "./core/choices";
</script>

<script lang="ts">
  import { tick, untrack } from "svelte";
  import { afterFormReset } from "./core/native-controls";
  import { commitSelectValue, focusSelectTrigger, isFirstInvalidSelect, readSelectOptions, readSelectValue, selectLabel, writeSelectValue, type SelectOption } from "./core/choices";
  import type { SearchOptions } from "./core/choice-search";
  import SearchSelect from "./SearchSelect.svelte";
  import { checkFieldName, getFieldContext } from "./a11y";
  import type { Snippet } from "svelte";
  import type { HTMLSelectAttributes } from "svelte/elements";
  import type { FieldControlProps } from "./core/field";
  import { select, type SelectSize } from "./select.variants";

  interface Props extends Omit<HTMLSelectAttributes, "children" | "class" | "value" | "size"> {
    /** The native option and optgroup content. */
    children?: Snippet;
    /** Flat caller-owned choices for compositions that do not need custom option markup. */
    options?: readonly SelectOption[];
    /** Performs an API search. Defaults to local fuzzy matching. */
    searchOptions?: SearchOptions;
    /** The native select, available for imperative focus. */
    ref?: HTMLSelectElement;
    /** Current native value, bindable for canonical compositions. */
    value?: HTMLSelectAttributes["value"];
    /** Initial uncontrolled native value, including arrays for multiple selection. */
    defaultValue?: HTMLSelectAttributes["value"];
    /** Called with the newly selected value (ADR 0026's value dialect); the native `onchange` still receives the Event. */
    onvaluechange?: (value: string) => void;
    /** The control height step, matching Button's `size` (default `md`). */
    size?: SelectSize | null;
    /** The native `size` attribute: the number of visible rows. */
    htmlSize?: number;
    /** Extra classes, merged over the canonical appearance. */
    class?: string;
  }

  let {
    ref = $bindable(),
    value = $bindable(),
    defaultValue,
    onvaluechange,
    onchange,
    searchOptions,
    children,
    options = [],
    size,
    htmlSize,
    class: className,
    ...rest
  }: Props = $props();

  const initial = untrack(() => value ?? defaultValue);
  let local = $state(initial);
  let element = $state<HTMLSelectElement>();
  let choices = $state<readonly SelectOption[]>();
  let added = $state<readonly SelectOption[]>([]);
  let fetched: readonly SelectOption[] = [];
  let current = $state<string | string[]>("");
  let label = $state("");
  let invalid = $state(false);
  const uid = $props.id();
  const fieldControl: FieldControlProps = $derived({
    id: `${uid}-trigger`,
    "aria-describedby": rest["aria-describedby"] ?? undefined,
    "aria-errormessage": rest["aria-errormessage"] ?? undefined,
    "aria-invalid": rest["aria-invalid"] === true || rest["aria-invalid"] === "true" ? "true" : undefined,
  });
  const enhanced = $derived(choices !== undefined);
  $effect(() => { if (ref !== element) ref = element; });
  $effect(() => {
    options; children;
    if (!element || initial === undefined) return;
    const selected = new Set((Array.isArray(initial) ? initial : [initial]).map(String));
    // Native reset uses defaultSelected, including for caller-owned optgroups.
    for (const option of element.options) option.defaultSelected = selected.has(option.value);
  });
  $effect(() => {
    rest.form;
    return afterFormReset(element?.form, () => {
      if (element) { local = readSelectValue(element); value = local; current = local; invalid = false; }
    });
  });
  $effect(() => {
    const native = element;
    if (!native) return;
    const refresh = () => {
      if (value !== undefined) writeSelectValue(native, value);
      choices = readSelectOptions(native, [...added, ...options]);
      current = readSelectValue(native);
    };
    refresh();
    const observer = new MutationObserver(refresh);
    observer.observe(native, { subtree: true, childList: true, characterData: true, attributes: true, attributeFilter: ["disabled", "label", "value"] });
    return () => observer.disconnect();
  });
  $effect(() => {
    if (enhanced && element === document.activeElement) focusSelectTrigger(element);
  });
  $effect(() => {
    rest["aria-label"]; rest["aria-labelledby"]; rest.id;
    if (element) label = selectLabel(element);
  });

  const search = $derived(searchOptions && (async (query: string, signal: AbortSignal) => {
    const results = await searchOptions(query, signal);
    if (!signal.aborted) fetched = results;
    return results;
  }));
  async function choose(next: string | string[]) {
    const native = element;
    if (!native) return;
    const ids = Array.isArray(next) ? next : [next];
    const missing = fetched.filter(option => ids.includes(option.value) && !choices?.some(choice => choice.value === option.value));
    if (missing.length) {
      added = [...added, ...missing];
      await tick();
      if (native !== element) return;
    }
    commitSelectValue(native, next);
  }

  // Wave 5A's accessible-name contract: inside a Field the label owns the
  // name; anywhere else a mounted control with no name warns in development.
  const insideField = getFieldContext() !== undefined;
  $effect(() => {
    if (!insideField) checkFieldName("Select", ref);
  });
</script>

<select
  {...rest}
  size={htmlSize}
  bind:this={element}
  bind:value={() => value ?? local, next => { local = next; value = next; }}
  tabindex={enhanced ? -1 : rest.tabindex}
  aria-hidden={enhanced ? true : rest["aria-hidden"]}
  onfocus={(event) => { rest.onfocus?.(event); if (enhanced) focusSelectTrigger(event.currentTarget); }}
  oninvalid={(event) => {
    rest.oninvalid?.(event);
    if (enhanced && !event.defaultPrevented) {
      event.preventDefault();
      invalid = true;
      if (isFirstInvalidSelect(event.currentTarget)) focusSelectTrigger(event.currentTarget);
    }
  }}
  onchange={(event) => {
    const next = event.currentTarget.value;
    current = readSelectValue(event.currentTarget);
    invalid = false;
    onchange?.(event);
    onvaluechange?.(next);
  }}
  class={enhanced ? "sr-only" : select({ size: size ?? "md", class: className })}>
  {#each options as option (option.value)}
    <option value={option.value} disabled={option.disabled}>{option.label}</option>
  {/each}
  {@render children?.()}
  {#each added.filter(option => !options.some(choice => choice.value === option.value)) as option (option.value)}<option value={option.value} disabled={option.disabled}>{option.label}</option>{/each}
</select>
{#if choices}
  {@const common = {
    label, options: choices, searchOptions: search, size: size ?? "md", disabled: rest.disabled ?? false,
    required: rest.required ?? false, clearable: false, triggerClass: className, form: false as const,
    error: invalid ? "Choose an option." : undefined, fieldControl,
  }}
  {#if rest.multiple}
    <SearchSelect {...common} multiple value={Array.isArray(current) ? current : []} onvaluechange={choose} />
  {:else}
    <SearchSelect {...common} multiple={false} value={typeof current === "string" ? current : ""} placeholder={choices.find(option => option.value === "")?.label} onvaluechange={choose} />
  {/if}
{/if}
