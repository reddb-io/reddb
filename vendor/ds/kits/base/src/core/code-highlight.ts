import { fetchEngine, initialEngine } from "#base/code-engine";
import type { CodeTokenizer } from "../code-block.variants";
import { BUILT_IN_GRAMMARS, CODE_HIGHLIGHT_LIMIT, codeLanguage, warnUnknownLanguage } from "./code-language-names";
import { warnDevelopment } from "./development";

// The package's `imports` map picks the start: every language on a server,
// none in a browser build, whose bundler then keeps them in their own chunk.
let engine = initialEngine;
let loading: Promise<boolean> | undefined;

/** Whether every language can be coloured now, without a request. */
export const codeEngineReady = (): boolean => engine !== undefined;

/** Fetches the languages the DS does not build in. Resolves to `false` when the request fails; the next call tries again. */
export function loadCodeEngine(): Promise<boolean> {
  loading ??= fetchEngine().then(
    (fetched) => {
      engine = fetched;
      return true;
    },
    () => {
      loading = undefined;
      warnDevelopment("CodeBlock", "could not load its languages, so the code stays plain", "Check that the page can reach the application's own script chunks.");
      return false;
    },
  );
  return loading;
}

export interface CodeHighlight {
  /** What colours the code now, or `undefined` for plain text. */
  grammar: CodeTokenizer | undefined;
  /** The language is known and its colours need `loadCodeEngine`. */
  pending: boolean;
}

const PLAIN: CodeHighlight = { grammar: undefined, pending: false };
const PENDING: CodeHighlight = { grammar: undefined, pending: true };

/** How a component colours `code` now: the caller's grammar, a built-in one, or the engine's once it is here. */
export function codeHighlight(
  component: string,
  language: string | undefined,
  grammar: CodeTokenizer | false | undefined,
  code: string,
): CodeHighlight {
  if (grammar === false) return PLAIN;
  if (grammar) return { grammar, pending: false };
  warnUnknownLanguage(component, language);
  const known = codeLanguage(language);
  if (!known || known === "text") return PLAIN;
  const now = BUILT_IN_GRAMMARS[known] ?? engine?.(known);
  if (now) return { grammar: now, pending: false };
  return code.length > CODE_HIGHLIGHT_LIMIT ? PLAIN : PENDING;
}

/** Whether the server already coloured this block, so a page that only shows it fetches nothing. */
export const isCodeColoured = (element: Element | null | undefined): boolean =>
  Boolean(element?.querySelector('[data-code-token]:not([data-code-token="text"])'));
