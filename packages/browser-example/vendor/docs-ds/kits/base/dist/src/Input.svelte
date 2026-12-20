<!--
  Input — the canonical Base text entry.

  It stays a native <input>: the complete platform attribute surface is spread
  through, including identity, autofill, constraints, validation, events and
  the native `size` attribute. `value` is bindable (`bind:value`), and `ref`
  is bindable for the rare caller that must move focus imperatively; ordinary
  focus remains the browser's own behavior.
-->
<script lang="ts">
  import { afterFormReset, associatedForm } from "./core/native-controls";
  import { checkFieldName, getFieldContext } from "./a11y";
  import { getContext, untrack } from "svelte";
  import type { HTMLInputAttributes } from "svelte/elements";
  import { input, type InputSize, type InputVariant } from "./input.variants";
  import { CONTROL_SIZE_CONTEXT, resolveControlSize, type ControlSize } from "./core/control-size";
  import { inputValue } from "./core/input";
  import { INPUT_GROUP_CONTEXT, groupPartClass, type InputGroupContext } from "./core/input-group";
  import { getQuietDefaults } from "./quiet-defaults";
  import { isQuiet, inputDefaultVariant } from "./core/quiet-defaults";

  interface Props extends Omit<HTMLInputAttributes, "class" | "value" | "size"> {
    /** The current value. Bindable: `bind:value` follows every keystroke. */
    value?: HTMLInputAttributes["value"];
    /** Called with the new value on every input; the native `oninput` still receives the Event. */
    onvaluechange?: (value: HTMLInputAttributes["value"]) => void;
    /** The native input element, available for imperative focus or selection. */
    ref?: HTMLInputElement;
    /** `xs`, `sm`, `md` (default) or `lg`, each relative to Density; `sm` to `lg` match Button's `size`. */
    size?: InputSize | null;
    /** The native `size` attribute: the visible width in characters. */
    htmlSize?: number;
    /** `outline` (default) on the page ground, or `filled`: a muted fill and a subtle edge that brightens on hover and focus; `filled` when unset inside an `AppearanceRegion` at Tiny in the Application Theme. */
    variant?: InputVariant;
    /**
     * Writes the text in the Code role's family, for a URL, a key or a query.
     * The size step keeps its height, inset and text size. Inside an
     * InputGroup it follows the group's `mono` unless set here.
     */
    mono?: boolean;
    /** Drops the inline inset, the edge and the ground at rest, so the text starts on its column (an editable pane title); the edge returns on hover and focus, beside the focus ring. */
    flush?: boolean;
    /** Extra classes, merged over the canonical appearance. */
    class?: string;
  }

  let {
    ref = $bindable(),
    value = $bindable(),
    size,
    htmlSize,
    variant: ownVariant,
    mono,
    flush = false,
    class: className,
    oninput,
    onvaluechange,
    ...rest
  }: Props = $props();
  const quietRegion = getQuietDefaults();
  const variant = $derived(ownVariant ?? inputDefaultVariant(isQuiet(quietRegion)));

  // The element stays the source of truth for what was typed. `value` follows
  // it on every input and is written back only when a caller supplies one, so a
  // Field (or any spread) re-rendering around an uncontrolled Input can never
  // blank it by passing `undefined` again.
  const initial = untrack(() => value);
  // A caller's reactive spread may replace its optional ref prop. The mounted
  // control remains the source of truth for imperative updates and focus.
  let element = $state<HTMLInputElement>();
  $effect(() => { if (ref !== element) ref = element; });
  $effect(() => {
    if (element && initial !== undefined && element.type !== "file") element.defaultValue = initial === null ? "" : String(initial);
  });

  // Keep bind:value in step with the browser without publishing a user edit.
  $effect(() => afterFormReset(associatedForm(element, rest.form), () => {
    if (element && element.type !== "file") value = inputValue(element);
  }));

  function handleInput(event: Event & { currentTarget: EventTarget & HTMLInputElement }): void {
    const element = event.currentTarget;
    value = inputValue(element);
    oninput?.(event);
    onvaluechange?.(value);
  }

  $effect(() => {
    const next = value;
    if (!element || next === undefined || element.type === "file") return;
    const text = next === null ? "" : String(next);
    if (text !== element.value) element.value = text;
  });

  // Wave 5A's accessible-name contract: inside a Field the label owns the
  // name; anywhere else a mounted control with no name warns in development.
  const insideField = getFieldContext() !== undefined;
  $effect(() => {
    if (!insideField) checkFieldName("Input", element);
  });

  const groupSize = getContext<ControlSize | undefined>(CONTROL_SIZE_CONTEXT);
  // Inside an InputGroup the Input is the field: the group's size, joined to its neighbours.
  const inputGroup = getContext<InputGroupContext | undefined>(INPUT_GROUP_CONTEXT);
  const resolvedSize = $derived(inputGroup ? (size ?? inputGroup.size) : resolveControlSize(size ?? undefined, groupSize));
  const resolvedMono = $derived(mono ?? inputGroup?.mono ?? false);
</script>

<input
  {...rest}
  size={htmlSize}
  value={initial}
  bind:this={element}
  oninput={handleInput}
  class={input({ size: resolvedSize, variant, mono: resolvedMono, flush, class: groupPartClass(inputGroup?.field, className) })}
/>
