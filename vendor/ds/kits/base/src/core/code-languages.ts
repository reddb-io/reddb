import hljs from "highlight.js/lib/core";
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
import type { CodeToken, CodeTokenizer } from "../code-block.variants";
import { BUILT_IN_GRAMMARS, codeLanguage, limited, warnUnknownLanguage, type CodeLanguage } from "./code-language-names";

export { CODE_HIGHLIGHT_LIMIT, CODE_LANGUAGES, codeLanguage, type CodeLanguage } from "./code-language-names";

/** highlight.js's languages; SQL and JSON have grammars of the DS's own. */
const ENGINE = { bash, css, go, javascript, python, rust, toml: ini, typescript, xml, yaml };

/** highlight.js's scopes in the DS's Syntax Roles. A scope that is absent keeps its parent's. */
const SCOPES: Readonly<Record<string, string>> = {
  keyword: "keyword", literal: "keyword", name: "keyword", "selector-tag": "keyword", "selector-class": "keyword", "selector-id": "keyword",
  type: "type", built_in: "type", class: "type", attr: "type", attribute: "type", meta: "type", section: "type",
  title: "function",
  string: "string", regexp: "string", symbol: "string", link: "string", char: "string",
  number: "number",
  comment: "comment", quote: "comment",
  subst: "text",
};

/** Where a language uses a scope for something else. */
const LANGUAGE_SCOPES: Readonly<Partial<Record<CodeLanguage, Readonly<Record<string, string>>>>> = {
  // A command or a CSS function, not a type.
  bash: { built_in: "function" },
  css: { built_in: "function" },
  // A key reads as it does in JSON.
  toml: { attr: "keyword" },
  yaml: { attr: "keyword" },
};

const ENTITIES: Readonly<Record<string, string>> = { "&amp;": "&", "&lt;": "<", "&gt;": ">", "&quot;": '"', "&#x27;": "'" };

function roleOf(classes: string, language: CodeLanguage, parents: readonly string[]): string | undefined {
  const [scope = "", ...modifiers] = classes.split(" ").map((name) => name.replace(/^hljs-/, ""));
  if (scope === "title" && modifiers.includes("class_")) return "type";
  // An object key or a parameter's name is a plain name; a JSX attribute sits in its tag.
  if (scope === "attr" && (language === "javascript" || language === "typescript") && !parents.includes("hljs-tag")) return undefined;
  return LANGUAGE_SCOPES[language]?.[scope] ?? SCOPES[scope];
}

/** `this` reads as a keyword. highlight.js gives `console` and `window` the same scope, and those are plain names. */
const LANGUAGE_VARIABLES = new Set(["this", "super", "self", "Self", "cls", "arguments"]);

/** What the text itself settles, where highlight.js's scope is too coarse. */
function refine(kind: string, value: string, parents: readonly string[]): string {
  const scope = parents.at(-1);
  if (scope === "hljs-variable language_") return LANGUAGE_VARIABLES.has(value) ? "keyword" : kind;
  // JSX and Svelte: `onClick={…}` holds an expression, not an unquoted string.
  if (kind === "string" && value.startsWith("{") && parents.at(-2) === "hljs-tag") return "text";
  return kind;
}

let engine: ReturnType<typeof hljs.newInstance> | undefined;

/** An instance of the DS's own, so an application's highlight.js keeps its languages. Made on first use: importing registers nothing. */
function instance() {
  if (!engine) {
    engine = hljs.newInstance();
    for (const [name, definition] of Object.entries(ENGINE)) engine.registerLanguage(name, definition);
  }
  return engine;
}

function engineGrammar(language: CodeLanguage): CodeTokenizer {
  return {
    tokenize(code): readonly CodeToken[] {
      const { value: html } = instance().highlight(code, { language, ignoreIllegals: true });
      const tokens: { kind: string; value: string }[] = [];
      const kinds = ["text"], parents: string[] = [];
      // highlight.js returns escaped text in class spans and nothing else.
      for (const [part, classes] of html.matchAll(/<span class="([^"]*)">|<\/span>|[^<]+/g)) {
        if (classes !== undefined) {
          kinds.push(roleOf(classes, language, parents) ?? kinds.at(-1)!);
          parents.push(classes);
        } else if (part === "</span>") {
          kinds.pop();
          parents.pop();
        } else {
          const value = part.replace(/&(?:amp|lt|gt|quot|#x27);/g, (entity) => ENTITIES[entity]!);
          const kind = refine(kinds.at(-1)!, value, parents);
          const last = tokens.at(-1);
          if (last?.kind === kind) last.value += value;
          else tokens.push({ kind, value });
        }
      }
      return tokens;
    },
  };
}

const grammars = new Map<CodeLanguage, CodeTokenizer>();

/** The grammar for a language's name or label, the same object each time, or `undefined` when it reads as plain text. */
export function codeGrammar(name: string | undefined): CodeTokenizer | undefined {
  const language = codeLanguage(name);
  if (!language || language === "text") return undefined;
  let grammar = grammars.get(language);
  if (!grammar) {
    grammar = BUILT_IN_GRAMMARS[language] ?? limited(engineGrammar(language));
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
