<!--
  The native control owns values, validation and form submission.
  The shared searchable picker provides the interactive interface after hydration.
-->
<script module lang="ts">
  export type { SelectOption } from "./core/choices";
</script>

<script lang="ts">
  import { getContext, setContext, tick, untrack } from "svelte";
  import { INPUT_GROUP_CONTEXT, groupPartClass, type InputGroupContext } from "./core/input-group";
  import { CONTROL_SIZE_CONTEXT, resolveControlSize, type ControlSize } from "./core/control-size";
  import { afterFormReset } from "./core/native-controls";
  import { commitSelectValue, emptySelectOptions, focusSelectTrigger, isFirstInvalidSelect, readSelectOptions, readSelectValue, selectLabel, writeSelectValue, type SelectOption } from "./core/choices";
  import type { SearchOptions } from "./core/choice-search";
  import type { SearchSelectContract } from "./core/contracts/searchselect";
  import SearchSelect from "./SearchSelect.svelte";
  import { checkFieldName, getFieldContext } from "./a11y";
  import type { Snippet } from "svelte";
  import type { HTMLSelectAttributes } from "svelte/elements";
  import type { FieldControlProps } from "./core/field";
  import { select, selectEmphasisClass, type SelectEmphasis, type SelectSize } from "./select.variants";

  interface Props extends Omit<HTMLSelectAttributes, "children" | "class" | "value" | "size" | "placeholder">,
    Pick<SearchSelectContract, "searchPlaceholder" | "emptyText"> {
    /** Hint for the empty trigger. Null uses the empty option label or the default hint. */
    placeholder?: string | null;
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
    /** Called with the newly selected value; the native `onchange` still receives the Event. */
    onvaluechange?: (value: string) => void;
    /** `xs`, `sm`, `md` (default) or `lg`, each relative to Density; `sm` to `lg` match Button's `size`. */
    size?: SelectSize | null;
    /** `default` or `strong`: `strong` sets the chosen value in bold, for a value that is the row's subject (an HTTP method, a status). */
    emphasis?: SelectEmphasis;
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
    placeholder,
    searchPlaceholder,
    emptyText,
    children,
    options = emptySelectOptions,
    size,
    emphasis = "default",
    htmlSize,
    class: className,
    ...rest
  }: Props = $props();

  // The server-rendered native select and the hydrated reset target share one snapshot.
  const defaults = untrack(() => {
    const initial = value ?? defaultValue;
    return initial === undefined ? undefined : new Set((Array.isArray(initial) ? initial : [initial]).map(String));
  });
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
    if (!element || !defaults) return;
    // Native reset uses defaultSelected, including for caller-owned optgroups.
    for (const option of element.options) option.defaultSelected = defaults.has(option.value);
  });
  $effect(() => {
    rest.form;
    return afterFormReset(element?.form, () => {
      if (element) { current = readSelectValue(element); value = current; invalid = false; }
    });
  });
  $effect(() => {
    const native = element;
    if (!native) return;
    // Keep the browser's default option when no value is supplied. Svelte's
    // bind:value reset handler can run before a later listener cancels reset.
    rest.disabled; rest.required; rest.multiple;
    const refresh = () => {
      if (value !== undefined) writeSelectValue(native, value);
      choices = readSelectOptions(native, [...added, ...options]);
      current = readSelectValue(native);
      if (native.validity.valid || !native.willValidate) invalid = false;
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

  const groupSize = getContext<ControlSize | undefined>(CONTROL_SIZE_CONTEXT);
  // Inside an InputGroup the Select leads the row. Its own trigger is no group action.
  const inputGroup = getContext<InputGroupContext | undefined>(INPUT_GROUP_CONTEXT);
  setContext(INPUT_GROUP_CONTEXT, undefined);
  const resolvedSize = $derived(inputGroup ? (size ?? inputGroup.size) : resolveControlSize(size ?? undefined, groupSize));
  const partClass = $derived(groupPartClass(inputGroup?.addon, className));
</script>

<select
  {...rest}
  size={htmlSize}
  bind:this={element}
  tabindex={enhanced ? -1 : rest.tabindex}
  aria-hidden={enhanced ? true : rest["aria-hidden"]}
  onfocus={(event) => { rest.onfocus?.(event); if (enhanced) focusSelectTrigger(event.currentTarget); }}
  oninvalid={(event) => {
    rest.oninvalid?.(event);
    if (enhanced && !event.defaultPrevented) {
      invalid = true;
      if (isFirstInvalidSelect(event.currentTarget)) focusSelectTrigger(event.currentTarget);
    }
  }}
  onchange={(event) => {
    const next = event.currentTarget.value;
    current = readSelectValue(event.currentTarget);
    value = current;
    invalid = false;
    onchange?.(event);
    onvaluechange?.(next);
  }}
  class={enhanced ? "sr-only" : select({ size: resolvedSize, emphasis, class: partClass })}>
  {#each options as option (option.value)}
    <option value={option.value} disabled={option.disabled} selected={defaults?.has(option.value)}>{option.label}</option>
  {/each}
  {@render children?.()}
  {#each added.filter(option => !options.some(choice => choice.value === option.value)) as option (option.value)}<option value={option.value} disabled={option.disabled}>{option.label}</option>{/each}
</select>
{#if choices}
  {@const common = {
    label, placeholder: placeholder ?? undefined, searchPlaceholder, emptyText, options: choices, searchOptions: search, size: resolvedSize, disabled: rest.disabled ?? false,
    required: rest.required ?? false, clearable: false, triggerClass: [partClass, selectEmphasisClass(emphasis)].filter(Boolean).join(" "), form: false as const,
    error: invalid ? "Choose an option." : undefined, fieldControl,
  }}
  {#if rest.multiple}
    <SearchSelect {...common} multiple value={Array.isArray(current) ? current : []} onvaluechange={choose} />
  {:else}
    <SearchSelect {...common} multiple={false} value={typeof current === "string" ? current : ""} placeholder={placeholder ?? choices.find(option => option.value === "")?.label} onvaluechange={choose} />
  {/if}
{/if}
