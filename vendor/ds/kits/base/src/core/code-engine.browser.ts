import type { EngineLanguage } from "./code-language-names";
import type { CodeTokenizer } from "../code-block.variants";

// Explicit paths give bundlers one entry per grammar. No user input becomes a module path.
const languages = {
  bash: () => import("highlight.js/lib/languages/bash"),
  css: () => import("highlight.js/lib/languages/css"),
  go: () => import("highlight.js/lib/languages/go"),
  javascript: () => import("highlight.js/lib/languages/javascript"),
  python: () => import("highlight.js/lib/languages/python"),
  rust: () => import("highlight.js/lib/languages/rust"),
  toml: () => import("highlight.js/lib/languages/ini"),
  typescript: () => import("highlight.js/lib/languages/typescript"),
  xml: () => import("highlight.js/lib/languages/xml"),
  yaml: () => import("highlight.js/lib/languages/yaml"),
} satisfies Record<EngineLanguage, () => Promise<unknown>>;

export const initialEngine = undefined;

export async function fetchEngine(language: EngineLanguage): Promise<CodeTokenizer> {
  const [{ engineGrammar }, definition] = await Promise.all([import("./code-engine-grammar"), languages[language]()]);
  return engineGrammar(language, definition.default);
}
