import { fetchEngine, initialEngine } from "#base/code-engine";
import type { CodeTokenizer } from "../code-block.variants";
import { BUILT_IN_GRAMMARS, CODE_HIGHLIGHT_LIMIT, codeLanguage, warnUnknownLanguage, type EngineLanguage } from "./code-language-names";
import { warnDevelopment } from "./development";

// Keys are canonical language names, shared by all components on the page.
const ready = new Map<EngineLanguage, CodeTokenizer>();
const loading = new Map<EngineLanguage, Promise<boolean>>();

export const codeEngineReady = (language: EngineLanguage): boolean => Boolean(initialEngine) || ready.has(language);

/** Share in-flight loads. Failure leaves the source readable and the language retryable. */
export function loadCodeEngine(language: EngineLanguage): Promise<boolean> {
  if (codeEngineReady(language)) return Promise.resolve(true);
  const pending = loading.get(language);
  if (pending) return pending;
  const request = fetchEngine(language).then(
    (grammar) => {
      ready.set(language, grammar);
      return true;
    },
    () => {
      warnDevelopment("Code", "could not load " + language + ", so the code stays plain", "Check that the page can reach the application's own script chunks.");
      return false;
    },
  ).finally(() => loading.delete(language));
  loading.set(language, request);
  return request;
}

export interface CodeHighlight {
  /** What colours the code now, or `undefined` for plain text. */
  grammar: CodeTokenizer | undefined;
  /** The language is known and its colours need `loadCodeEngine`. */
  pending?: EngineLanguage;
}

const PLAIN: CodeHighlight = { grammar: undefined };

/** How a component colours `code` now: the caller's grammar, a built-in one, or the engine's once it is here. */
export function codeHighlight(
  component: string,
  language: string | undefined,
  grammar: CodeTokenizer | false | undefined,
  code: string,
): CodeHighlight {
  if (grammar === false) return PLAIN;
  if (grammar) return { grammar };
  warnUnknownLanguage(component, language);
  const known = codeLanguage(language);
  if (!known || known === "text") return PLAIN;
  if (known === "sql" || known === "json") return { grammar: BUILT_IN_GRAMMARS[known] };
  if (code.length > CODE_HIGHLIGHT_LIMIT) return PLAIN;
  const now = initialEngine?.(known) ?? ready.get(known);
  return now ? { grammar: now } : { grammar: undefined, pending: known };
}

/** Whether the server already coloured this block, so a page that only shows it fetches nothing. */
export const isCodeColoured = (element: Element | null | undefined): boolean =>
  Boolean(element?.querySelector('[data-code-token]:not([data-code-token="text"])'));
