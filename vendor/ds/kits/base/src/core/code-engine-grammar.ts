import hljs from "highlight.js/lib/core";
import type { LanguageFn } from "highlight.js";
import type { CodeToken, CodeTokenizer } from "../code-block.variants";
import { limited, type CodeLanguage, type EngineLanguage } from "./code-language-names";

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

/** Isolate each grammar so tokenisation never depends on which other samples the page has shown. */
export function engineGrammar(language: EngineLanguage, definition: LanguageFn): CodeTokenizer {
  const engine = hljs.newInstance();
  engine.registerLanguage(language, definition);
  return limited({
    tokenize(code): readonly CodeToken[] {
      const { value: html } = engine.highlight(code, { language, ignoreIllegals: true });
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
  });
}
