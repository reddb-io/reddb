<!-- A closed choice control with search inside its Popover and optional multiple selection. -->
<script lang="ts">
  import { portalAppearance } from "./portal-appearance.svelte";
  import type { SearchSelectContract } from "./core/contracts/searchselect";
  import { afterFormReset, associatedForm } from "./core/native-controls";
  import { getContext, tick, untrack } from "svelte";
  import { CONTROL_SIZE_CONTEXT, buttonStep, resolveControlSize, type ControlSize } from "./core/control-size";
  import { focusMovedOutside } from "./core/focus-scope";
  import { mergeChoices, requestChoices, type SearchResult } from "./core/choice-search";
  import { isFirstInvalidSelect, writeSelectValue } from "./core/choices";
  import type { FieldControlProps } from "./core/field";
  import { Combobox as Bits, Popover } from "bits-ui";
  import Field from "./Field.svelte";
  import Button from "./Button.svelte";
  import Icon from "./Icon.svelte";
  import { input } from "./input.variants";
  import { popover } from "./popover.variants";
  import type { InputSize } from "./input.variants";
  import { searchSelect, searchSelectOptions, type SearchSelectOption } from "./search-select.variants";
  import { selectSeriesClass } from "./select.variants";

  interface Common extends SearchSelectContract {
    /** Extra classes merged onto the Field root. */
    class?: string;
    /** Called when the Popover opens or closes. */
    onopenchange?: (open: boolean) => void;
  }
  interface Single extends Common {
    /** Enable multiple selection and removable chips. Defaults to false. */
    multiple?: false;
    /** Selected string in single mode, or string array in multiple mode; use bind:value. */
    value?: string;
    /** Called with a string in single mode or string array in multiple mode, including clearing and chip removal. */
    onvaluechange?: (value: string) => void;
  }
  interface Multiple extends Common {
    /** Enable multiple selection and removable chips. */
    multiple: true;
    /** Selected values; use bind:value to keep them synchronized. */
    value?: string[];
    /** Called with selected values after selection, removal or clearing. */
    onvaluechange?: (value: string[]) => void;
  }
  type Props = Single | Multiple;

  let {
    label, options, searchOptions, multiple = false, value = $bindable(multiple ? [] : ""), name, form, fieldControl,
    help, error, required = false, disabled = false,
    placeholder = "Choose an option", searchPlaceholder = "Search options",
    emptyText = "No matching options", requiredMessage = "Choose at least one option.",
    clearable = true, open = $bindable(false), size: ownSize,
    class: className, triggerClass, contentClass, onvaluechange, onopenchange,
  }: Props = $props();
  const groupSize = getContext<ControlSize | undefined>(CONTROL_SIZE_CONTEXT);
  const fieldSize = $derived(resolveControlSize(ownSize, groupSize));
  const styles = searchSelect();
  const uid = $props.id();
  const listId = `${uid}-listbox`;
  let query = $state("");
  let remote = $state<SearchResult>();
  let remembered = $state<readonly SearchSelectOption[]>([]);
  let tabExit = false;
  let invalid = $state(false);
  let nativeSelect = $state<HTMLSelectElement>();
  let anchor = $state<HTMLDivElement>();
  const initial = untrack(() => value);
  const selected = $derived(Array.isArray(value) ? value : value ? [value] : []);
  const result = $derived(remote?.query === query ? remote : undefined);
  const available = $derived(searchOptions ? mergeChoices(remembered, options, result?.options ?? []) : options);
  const selectedLabels = $derived(selected.map(id => available.find(option => option.value === id)?.label ?? id));
  const summary = $derived(selectedLabels.length > 1 ? `${selectedLabels.length} selected` : selectedLabels[0] ?? placeholder);
  // One chosen option that names a kind reads in its series' copy ink, as in the list.
  const summarySeries = $derived(selected.length === 1 ? available.find(option => option.value === selected[0])?.series : undefined);
  const filtered = $derived(searchOptions ? result?.options ?? (query ? [] : options) : searchSelectOptions(options, query));
  const searchStatus = $derived(searchOptions && !result ? "Searching…" : result?.failed ? "Could not load options" : emptyText);
  const busy = $derived(open && !disabled && searchOptions && !result ? true : undefined);
  const fieldError = $derived(error ?? (invalid && required && !disabled && !selected.length ? requiredMessage : undefined));

  $effect(() => { if (!open) query = ""; });
  $effect(() => {
    remote = undefined;
    if (open && !disabled && searchOptions) return requestChoices(searchOptions, query, next => { remote = next; });
  });
  $effect(() => { if (disabled && open) changeOpen(false); });
  $effect(() => afterFormReset(associatedForm(nativeSelect, form || undefined), () => {
    invalid = false;
    open = false;
    query = "";
    value = initial;
    if (nativeSelect) writeSelectValue(nativeSelect, initial);
  }));
  function nativeChange(event: Event): void {
    const select = event.currentTarget as HTMLSelectElement;
    change(multiple ? [...select.selectedOptions].map(option => option.value) : select.value);
  }
  function focusTrigger(): void {
    anchor?.querySelector<HTMLButtonElement>("[data-search-select-trigger]")?.focus();
  }
  function nativeInvalid(event: Event): void {
    invalid = true;
    if (isFirstInvalidSelect(event.currentTarget as HTMLSelectElement)) focusTrigger();
  }
  function change(next: string | string[]): void {
    if (searchOptions) {
      const ids = Array.isArray(next) ? next : [next];
      remembered = available.filter(option => ids.includes(option.value));
    }
    value = next;
    invalid = false;
    if (multiple) (onvaluechange as ((value: string[]) => void) | undefined)?.(Array.isArray(next) ? next : []);
    else (onvaluechange as ((value: string) => void) | undefined)?.(typeof next === "string" ? next : "");
  }
  function changeOpen(next: boolean): void {
    open = next;
    query = "";
    onopenchange?.(next);
  }
  async function choose(next: string | string[]): Promise<void> {
    const changed = Array.isArray(next) ? next.find(id => !selected.includes(id)) ?? selected.find(id => !next.includes(id)) : next;
    change(next);
    if (!multiple) { changeOpen(false); return; }
    // Bits writes the picked label after reporting selection. Mirror that
    // write, then clear it so the next search starts with the complete list.
    query = available.find(option => option.value === changed)?.label ?? "";
    await tick();
    query = "";
  }
  function searchKeydown(event: KeyboardEvent): void {
    if (event.key !== "Tab") return;
    event.stopPropagation();
    tabExit = !event.shiftKey;
    if (event.shiftKey) event.preventDefault();
    else focusTrigger();
    if (open) changeOpen(false);
  }
  function remove(id: string): void {
    // Move focus before removing the focused chip, so it never falls to the document body.
    focusTrigger();
    change(multiple ? selected.filter(candidate => candidate !== id) : "");
  }
  function clear(): void {
    focusTrigger();
    change(multiple ? [] : "");
  }
  const portal = portalAppearance(() => open);
</script>

{#if fieldControl}
  <div class={styles.root({ class: className })}>
    {@render picker({ ...fieldControl, "aria-invalid": fieldError ? "true" : fieldControl["aria-invalid"], "aria-errormessage": fieldError ? `${uid}-error` : fieldControl["aria-errormessage"] })}
    {#if fieldError}<span id={`${uid}-error`} class="sr-only" role="alert">{fieldError}</span>{/if}
  </div>
{:else}
  <Field {label} {help} error={fieldError} {required} class={styles.root({ class: className })}>
    {#snippet children(control)}{@render picker(control)}{/snippet}
  </Field>
{/if}

{#snippet picker(control: FieldControlProps)}
    <div class="grid gap-[var(--reddb-spatial-gap-sm)]" data-search-select data-search-select-owner={control.id} data-multiple={multiple}>
      {#if form !== false}
        {#if multiple}
          <select bind:this={nativeSelect} {value} multiple {name} {form} {disabled} {required} tabindex="-1" aria-hidden="true" class="sr-only" onchange={nativeChange} onfocus={focusTrigger} oninvalid={nativeInvalid}>
            {@render nativeOptions()}
          </select>
        {:else}
          <select bind:this={nativeSelect} {value} {name} {form} {disabled} {required} tabindex="-1" aria-hidden="true" class="sr-only" onchange={nativeChange} onfocus={focusTrigger} oninvalid={nativeInvalid}>
            {#if !available.some(option => option.value === "")}<option value="">{placeholder}</option>{/if}
            {@render nativeOptions()}
          </select>
        {/if}
      {/if}
      {#snippet nativeOptions()}{#each available as option (option.value)}<option value={option.value} disabled={option.disabled}>{option.label}</option>{/each}{/snippet}
      <div {...portal.anchor} bind:this={anchor} class={styles.row()}>
        <Popover.Root bind:open onOpenChange={changeOpen}>
          <Popover.Trigger>
            {#snippet child({ props })}
              <Button {...props} id={control.id} {disabled} size={buttonStep(fieldSize)}
                aria-label={`${summary}, ${label}${required ? ", required" : ""}`} aria-describedby={control["aria-describedby"]}
                aria-invalid={control["aria-invalid"]} aria-errormessage={control["aria-errormessage"]} 
                class={input({ size: fieldSize, class: styles.trigger({ class: triggerClass }) })}
                onkeydown={(event: KeyboardEvent) => { if (event.key === "ArrowDown" || event.key === "ArrowUp") { event.preventDefault(); changeOpen(true); } }}
                aria-busy={busy} data-search-select-trigger>
                <span class={styles.summary({ class: !selected.length ? styles.placeholder() : selectSeriesClass(summarySeries) })}>{summary}</span>
                <Icon icon="chevron-down" size="text" class={styles.chevron({ withClear: clearable && selected.length > 0 })} aria-hidden="true" />
              </Button>
            {/snippet}
          </Popover.Trigger>
          <Popover.Portal to={portal.container}>
            <Popover.Content {...portal.attributes} aria-label={label} sideOffset={portal.gap} collisionPadding={8} align="start" trapFocus={false} customAnchor={anchor}
              onCloseAutoFocus={(event) => { if (tabExit || focusMovedOutside(anchor, "[data-search-select-surface]")) event.preventDefault(); tabExit = false; }}
              class={popover({ class: styles.content({ class: contentClass }) })} data-search-select-surface data-search-select-owner={control.id}>
              {#if multiple}
                <Bits.Root type="multiple" value={selected} onValueChange={choose} inputValue={query} items={[...available]} open onOpenChange={(next) => { if (!next && open) changeOpen(false); }}>
                  {@render choices()}
                </Bits.Root>
              {:else}
                <Bits.Root type="single" value={typeof value === "string" ? value : ""} onValueChange={choose} inputValue={query} items={[...available]} allowDeselect={false} open onOpenChange={(next) => { if (!next && open) changeOpen(false); }}>
                  {@render choices()}
                </Bits.Root>
              {/if}
            </Popover.Content>
          </Popover.Portal>
        </Popover.Root>
        {#if clearable && selected.length}
          <Button variant="ghost" size={buttonStep(fieldSize)} {disabled} class={styles.clear()} aria-label={`Clear ${label}`} title={`Clear ${label}`} onclick={clear} data-search-select-clear><Icon icon="x" size="text" aria-hidden="true" /></Button>
        {/if}
      </div>
      {#if multiple && selected.length}
        <ul class={styles.chips()} aria-label={`Selected ${label}`}>
          {#each selected as id, index (id)}
            <li class="min-w-0 max-w-full">
              <Button variant="secondary" size="sm" class={styles.chip()} {disabled} aria-label={`${selectedLabels[index]}, remove from ${label}`} onclick={() => remove(id)} data-search-select-chip>
                <span class="min-w-0 truncate">{selectedLabels[index]}</span><Icon icon="x" size="text" aria-hidden="true" />
              </Button>
            </li>
          {/each}
        </ul>
      {/if}
      <span class="sr-only" role="status">{selectedLabels.length ? selectedLabels.join(", ") : "No options selected"}</span>
    </div>
    {#snippet choices()}
      <Bits.Input aria-busy={busy} aria-label={`Search ${label}`} aria-controls={listId} placeholder={searchPlaceholder} class={input({ size: fieldSize, class: styles.search() })} onkeydown={searchKeydown}
        oninput={(event) => (query = event.currentTarget.value)}>
        {#snippet child({ props })}
          <input {...props} aria-expanded={filtered.length > 0} aria-controls={filtered.length ? listId : undefined} aria-activedescendant={filtered.length && typeof props["aria-activedescendant"] === "string" ? props["aria-activedescendant"] : undefined} />
        {/snippet}
      </Bits.Input>
      {#if filtered.length}
      <Bits.ContentStatic id={listId} aria-label={label} class={styles.list()} onEscapeKeydown={(event) => { event.preventDefault(); changeOpen(false); }}>
        <Bits.Viewport>
          {#each filtered as option (option.value)}
            <Bits.Item value={option.value} label={option.label} disabled={option.disabled} aria-disabled={option.disabled || undefined} class={styles.item()}>
              <span class={styles.option({ class: option.disabled ? undefined : selectSeriesClass(option.series) })}>{option.label}{#if option.description}<span class={styles.description()}>{option.description}</span>{/if}</span>
              {#if selected.includes(option.value)}<span aria-hidden="true" class="inline-flex shrink-0"><Icon icon="check" size="md" /></span><span class="sr-only">Selected</span>{/if}
            </Bits.Item>
          {/each}
        </Bits.Viewport>
      </Bits.ContentStatic>
      {:else}<span class={styles.empty()} role="status">{searchStatus}</span>{/if}
    {/snippet}
{/snippet}
