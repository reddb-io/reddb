import type { SelectOption } from "./choices";

/** A consumer-provided search request. Use the signal to cancel superseded requests. */
export type CollectionSearch<Item> = (query: string, signal: AbortSignal) => Promise<readonly Item[]>;
export type SearchOptions = CollectionSearch<SelectOption>;

interface SearchableItem {
  label: string;
  description?: string;
  keywords?: readonly string[];
  group?: string;
}

function normalize(text: string): string {
  return text.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase();
}

function withinOneEdit(term: readonly string[], word: readonly string[]): boolean {
  if (Math.abs(term.length - word.length) > 1) return false;
  let i = 0;
  while (i < term.length && term[i] === word[i]) i++;
  let j = i;
  if (term.length >= word.length) i++;
  if (word.length >= term.length) j++;
  if (term.length === word.length && term[i - 1] === word[j] && term[i] === word[j - 1]) {
    i++;
    j++;
  }
  while (i < term.length && term[i] === word[j]) { i++; j++; }
  return i >= term.length && j >= word.length;
}

/** Match every term, putting substring matches ahead of single-edit word matches. */
export function searchChoices<Item extends SearchableItem>(items: readonly Item[], query: string): readonly Item[] {
  const terms = normalize(query).trim().split(/\s+/).filter(Boolean)
    .map(text => ({ text, chars: Array.from(text) }));
  if (!terms.length) return items;
  const ranked = items.flatMap(item => {
    const text = normalize([item.label, item.description, item.group, ...(item.keywords ?? [])].filter(Boolean).join(" "));
    const missed = terms.filter(term => !text.includes(term.text));
    if (missed.length) {
      if (missed.some(term => term.chars.length < 4)) return [];
      const words = text.split(/[^\p{L}\p{N}]+/u).filter(Boolean).map(word => Array.from(word));
      if (!missed.every(term => words.some(word => withinOneEdit(term.chars, word)))) return [];
    }
    return [{ item, edits: missed.length }];
  });
  return ranked.sort((a, b) => a.edits - b.edits).map(({ item }) => item);
}

/** A query is not a selection. Never serialize a stale ID behind edited text. */
export function comboboxValue(options: readonly SelectOption[], value: string, text: string): string {
  const option = options.find(item => item.value === value);
  return option && !option.disabled && option.label === text ? value : "";
}

/** Keep constraint validation on the visible text field. Empty input uses native required. */
export function validateCombobox(input: HTMLInputElement, value: string): void {
  input.setCustomValidity(input.required && !input.disabled && input.value && !value ? "Choose an option." : "");
}

/** Combine available choices by value. Later sources supply fresher labels and states. */
export function mergeChoices(...sources: (readonly SelectOption[])[]): SelectOption[] {
  return [...new Map(sources.flat().map(option => [option.value, option])).values()];
}

export type SearchResult<Item = SelectOption> = { query: string; options: readonly Item[]; failed?: true };

/** Debounce typed queries and ignore late results even when the caller cannot abort I/O. */
export function requestChoices<Item>(search: CollectionSearch<Item>, query: string, report: (result: SearchResult<Item>) => void): () => void {
  const controller = new AbortController();
  const timer = setTimeout(async () => {
    try {
      const options = await search(query.trim(), controller.signal);
      if (!controller.signal.aborted) report({ query, options });
    } catch {
      if (!controller.signal.aborted) report({ query, options: [], failed: true });
    }
  }, query.trim() ? 200 : 0);
  return () => {
    clearTimeout(timer);
    controller.abort();
  };
}

/** Serialize one page of a suggestion lookup. The endpoint owns its allowed filter names. */
export function collectionSearchParams(query: string, options: {
  /** Page size, from 1 to 100. Defaults to 25 suggestions. */
  limit?: number;
  /** Opaque continuation from the same query, filters and scope. */
  cursor?: string;
  /** Exact filters. Repeat values for alternatives within a field. */
  filters?: Readonly<Record<string, string | readonly string[]>>;
} = {}): URLSearchParams {
  const limit = options.limit ?? 25;
  if (!Number.isInteger(limit) || limit < 1 || limit > 100) throw new RangeError("limit must be an integer from 1 to 100");
  const params = new URLSearchParams({ q: query.trim(), limit: String(limit) });
  if (options.cursor) params.set("cursor", options.cursor);
  for (const [name, values] of Object.entries(options.filters ?? {})) {
    if (!/^[a-z][a-z0-9_]*$/.test(name)) throw new TypeError("Invalid search filter name");
    for (const value of typeof values === "string" ? [values] : values) params.append('filter[' + name + ']', value);
  }
  return params;
}
