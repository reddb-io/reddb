import { engineGrammar } from "./code-engine-grammar";
import bash from "highlight.js/lib/languages/bash";
import css from "highlight.js/lib/languages/css";
import go from "highlight.js/lib/languages/go";
import ini from "highlight.js/lib/languages/ini";
import javascript from "highlight.js/lib/languages/javascript";
import python from "highlight.js/lib/languages/python";
import rust from "highlight.js/lib/languages/rust";
import typescript from "highlight.js/lib/languages/typescript";
import xml from "highlight.js/lib/languages/xml";
import yaml from "highlight.js/lib/languages/yaml";
import type { CodeTokenizer } from "../code-block.variants";
import { BUILT_IN_GRAMMARS, codeLanguage, warnUnknownLanguage, type CodeLanguage } from "./code-language-names";

export { CODE_HIGHLIGHT_LIMIT, CODE_LANGUAGES, codeLanguage, type CodeLanguage } from "./code-language-names";

/** highlight.js's languages; SQL and JSON have grammars of the DS's own. */
const ENGINE = { bash, css, go, javascript, python, rust, toml: ini, typescript, xml, yaml };

const grammars = new Map<CodeLanguage, CodeTokenizer>();

/** The grammar for a language's name or label, the same object each time, or `undefined` when it reads as plain text. */
export function codeGrammar(name: string | undefined): CodeTokenizer | undefined {
  const language = codeLanguage(name);
  if (!language || language === "text") return undefined;
  if (language === "sql" || language === "json") return BUILT_IN_GRAMMARS[language];
  let grammar = grammars.get(language);
  if (!grammar) {
    grammar = engineGrammar(language, ENGINE[language]);
    grammars.set(language, grammar);
  }
  return grammar;
}

/**
 * The grammar a component paints with: the caller's own, none when it passes
 * `false`, or the one its `language` names.
 */
export function resolveCodeGrammar(
  component: string,
  language: string | undefined,
  grammar: CodeTokenizer | false | undefined,
): CodeTokenizer | undefined {
  if (grammar === false) return undefined;
  if (grammar) return grammar;
  warnUnknownLanguage(component, language);
  return codeGrammar(language);
}
