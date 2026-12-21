<!-- A Field-bound typeahead whose input retains focus while Bits UI owns listbox semantics. -->
<script lang="ts">
  import { afterFormReset } from "./core/native-controls";
  import { getContext, untrack } from "svelte";
  import { CONTROL_SIZE_CONTEXT, coreControlSize, resolveControlSize, type ControlSize } from "./core/control-size";
  import { portalAppearance } from "./portal-appearance.svelte";
  import type { ComboboxContract } from "./core/contracts/combobox";
  import { Combobox as Bits } from "bits-ui";
  import Field from "./Field.svelte";
  import Icon from "./Icon.svelte";
  import { input } from "./input.variants";
  import { comboboxValue, mergeChoices, requestChoices, searchChoices, validateCombobox, type SearchResult } from "./core/choice-search";
  import { combobox, type ComboboxOption, type ComboboxSize } from "./combobox.variants";
  import { popover } from "./popover.variants";

  interface Props extends ComboboxContract {
    /** Extra classes merged onto the Field root that wraps the label, input and messages. */
    class?: string;
    /** Called with the option's `value` when the user selects an option. */
    onvaluechange?: (value: string) => void;
    /**
     * Called with the input text as the user types, and with the option's label after a selection.
     */
    oninputvaluechange?: (value: string) => void;
    /** Called with the next open state when the listbox opens or closes. */
    onopenchange?: (open: boolean) => void;
  }

  let {
    label,
    options,
    searchOptions,
    name,
    value = $bindable(""),
    inputValue = $bindable(options.find((option) => option.value === value)?.label ?? ""),
    help,
    error,
    required = false,
    disabled = false,
    placeholder,
    open = $bindable(false),
    size: ownSize,
    class: className,
    inputClass,
    contentClass,
    itemClass,
    onvaluechange,
    oninputvaluechange,
    onopenchange,
  }: Props = $props();

  const groupSize = getContext<ControlSize | undefined>(CONTROL_SIZE_CONTEXT);
  const fieldSize = $derived(coreControlSize(resolveControlSize(ownSize, groupSize)));
  const styles = $derived(combobox({ size: fieldSize }));
  let remote = $state<SearchResult>();
  let remembered = $state<ComboboxOption>();
  $effect(() => {
    remote = undefined;
    if (open && !disabled && searchOptions) return requestChoices(searchOptions, inputValue, next => { remote = next; });
  });
  const result = $derived(remote?.query === inputValue ? remote : undefined);
  const filteredOptions = $derived(searchOptions ? result?.options ?? [] : searchChoices(options, inputValue));
  const available = $derived(searchOptions
    ? mergeChoices(remembered ? [remembered] : [], options, result?.options ?? []) : options);
  const committed = $derived(comboboxValue(available, value, inputValue));
  const initial = untrack(() => ({ value, inputValue }));
  let element = $state<HTMLInputElement | null>(null);
  $effect(() => {
    required; disabled; inputValue;
    if (element) validateCombobox(element, committed);
  });
  $effect(() => {
    if (disabled && open) open = false;
  });
  $effect(() => afterFormReset(element?.form, () => {
    open = false;
    value = initial.value;
    inputValue = initial.inputValue;
    if (element) element.value = inputValue;
  }));
  const status = $derived(searchOptions && !result ? "Searching…" : result?.failed ? "Could not load options" : "No matching options");

  function handleInput(event: Event): void {
    if (disabled) return;
    const text = (event.currentTarget as HTMLInputElement).value;
    // Paste and autofill can arrive without the keydown Bits uses to open the list.
    if (text && !open && !(event as InputEvent).isComposing) {
      open = true;
      onopenchange?.(true);
    }
    if (value && !comboboxValue(available, value, text)) {
      value = "";
      onvaluechange?.("");
    }
    inputValue = text;
    oninputvaluechange?.(text);
  }

  function handleValueChange(nextValue: string): void {
    value = nextValue;
    const choice = available.find(option => option.value === nextValue);
    if (searchOptions) remembered = choice;
    inputValue = choice?.label ?? "";
    onvaluechange?.(nextValue);
    oninputvaluechange?.(inputValue);
  }
  const portal = portalAppearance(() => open);
</script>

<Field {label} {help} {error} {required} class={styles.root({ class: className })}>
  {#snippet children(control)}
    {#if name}<input type="hidden" {name} value={committed} {disabled} />{/if}
    <Bits.Root
      type="single"
      items={[...available]}
      {disabled}
      {inputValue}
      bind:value
      bind:open
      onValueChange={handleValueChange}
      onOpenChange={onopenchange}
    >
      <div class={styles.control()} data-combobox>
        <Bits.Input
          {...portal.anchor}
          {...control}
          bind:ref={element}
          clearOnDeselect={false}
          aria-required={required || undefined}
          aria-busy={open && !disabled && searchOptions && !result ? true : undefined}
          {placeholder}
          oninput={handleInput}
          class={input({ size: fieldSize, class: styles.input({ class: inputClass }) })}
        />
      </div>

      <Bits.Portal to={portal.container}>
        <Bits.Content
          sideOffset={portal.gap}
          collisionPadding={8}
          avoidCollisions={true}
          {...portal.attributes}
          data-combobox-surface
          data-avoid-collisions="true"
          class={popover({ class: styles.content({ class: contentClass }) })}
        >
          <Bits.Viewport>
            {#each filteredOptions as option (option.value)}
              <Bits.Item
                value={option.value}
                label={option.label}
                disabled={option.disabled}
                class={styles.item({ class: itemClass })}
              >
                <span class="min-w-0 wrap-break-word">{option.label}</span>
                {#if option.value === value}
                  <span class={styles.indicator()} aria-hidden="true"><Icon icon="check" size="md" /></span>
                  <span class="sr-only">Selected</span>
                {/if}
              </Bits.Item>
            {:else}
              <span class={styles.empty()} role="status" data-combobox-empty>{status}</span>
            {/each}
          </Bits.Viewport>
        </Bits.Content>
      </Bits.Portal>
    </Bits.Root>
  {/snippet}
</Field>
