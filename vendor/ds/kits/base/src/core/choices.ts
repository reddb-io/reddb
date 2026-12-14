/** One flat native Select option; richer groups arrive as native option children. */
export interface SelectOption {
  /** Native serialized value. */
  value: string;
  /** Visible option name. */
  label: string;
  /** Keep this option unavailable to native selection. */
  disabled?: boolean;
  /** Supporting text shown beneath the label and included in search. */
  description?: string;
  /** Other searchable terms, such as codes or aliases. */
  keywords?: readonly string[];
}

/** Native selected values; multiple selections preserve option order. */
export type SelectValue = string | number | readonly string[];

/** Read native selection for binding and reset; callbacks keep their first-value dialect. */
export function readSelectValue(element: HTMLSelectElement): string | string[] {
  return element.multiple ? Array.from(element.selectedOptions, option => option.value) : element.value;
}

/** Apply a controlled selection after native form reset without dispatching change. */
export function writeSelectValue(element: HTMLSelectElement, value: SelectValue): void {
  const values = new Set((Array.isArray(value) ? value : [value]).map(String));
  let matched = false;
  for (const option of element.options) {
    const selected: boolean = values.has(option.value) && (element.multiple || !matched);
    option.selected = selected;
    matched ||= selected;
  }
  if (!matched && !element.multiple) element.selectedIndex = -1;
}

/** Keep native optgroup, disabled and option-label semantics while enriching flat choices. */
export function readSelectOptions(element: HTMLSelectElement, choices: readonly SelectOption[]): SelectOption[] {
  const metadata = new Map(choices.map(option => [option.value, option]));
  const unique = new Map<string, SelectOption>();
  for (const option of element.options) {
    if (unique.has(option.value)) continue;
    const group = option.closest("optgroup");
    const declared = metadata.get(option.value);
    unique.set(option.value, {
      ...declared,
      value: option.value,
      label: option.label,
      disabled: option.disabled || group?.disabled,
      description: declared?.description ?? group?.label,
      keywords: group?.label ? [...(declared?.keywords ?? []), group.label] : declared?.keywords,
    });
  }
  return [...unique.values()];
}

/** Read an existing label association for the enhanced trigger, including external labels. */
export function selectLabel(element: HTMLSelectElement): string {
  const root = element.getRootNode() as Document | ShadowRoot;
  const referenced = element.getAttribute("aria-labelledby")?.trim().split(/\s+/)
    .map(id => root.getElementById(id)?.textContent?.trim()).filter(Boolean).join(" ");
  const labels = Array.from(element.labels ?? [], label => {
    const copy = label.cloneNode(true) as HTMLLabelElement;
    for (const control of copy.querySelectorAll("select, input, button, .sr-only, [aria-hidden=true], [data-search-select]")) control.remove();
    return copy.textContent?.trim();
  }).filter(Boolean).join(" ");
  return referenced || element.getAttribute("aria-label") || labels || element.title || "Options";
}

/** Forward a picker selection through the native value and its normal change event. */
export function commitSelectValue(element: HTMLSelectElement, value: string | string[]): void {
  writeSelectValue(element, value);
  element.dispatchEvent(new Event("change", { bubbles: true }));
}

/** Focus the visible picker from the native label, tab, ref or validation path. */
export function focusSelectTrigger(element: HTMLSelectElement): void {
  element.nextElementSibling?.querySelector<HTMLButtonElement>("[data-search-select-trigger]")?.focus();
}

/** Respect native validation order, including controls associated by a form ID. */
export function isFirstInvalidSelect(element: HTMLSelectElement): boolean {
  const form = element.form;
  if (!form) return true;
  return Array.from(form.elements).find(control => {
    if (!("willValidate" in control)) return false;
    const candidate = control as HTMLInputElement;
    return candidate.willValidate && !candidate.validity.valid;
  }) === element;
}
