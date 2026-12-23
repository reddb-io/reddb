import type { CodeTokenizer } from "../code-block.variants";
import { warnDevelopment } from "./development";
import { jsonCodeGrammar } from "./json-code";
import { sqlCodeGrammar } from "./sql-code";

/** The languages the DS highlights by name. */
export const CODE_LANGUAGES = [
  "bash", "css", "go", "javascript", "json", "python", "rust", "sql", "toml", "typescript", "xml", "yaml",
] as const;
export type CodeLanguage = (typeof CODE_LANGUAGES)[number];
export type EngineLanguage = Exclude<CodeLanguage, "sql" | "json">;

/** Other names a language goes by: a Markdown fence, a file extension or a reader's label. */
const ALIASES: Readonly<Record<string, CodeLanguage | "text">> = {
  sh: "bash", shell: "bash", zsh: "bash", console: "bash", terminal: "bash",
  golang: "go",
  js: "javascript", jsx: "javascript", mjs: "javascript", cjs: "javascript", node: "javascript", "node.js": "javascript",
  json5: "json", jsonc: "json", jsonl: "json", "json-ld": "json",
  py: "python", rs: "rust",
  rql: "sql", redql: "sql", reddb: "sql", postgres: "sql", postgresql: "sql", sqlite: "sql", mysql: "sql",
  ini: "toml",
  ts: "typescript", tsx: "typescript", mts: "typescript", cts: "typescript",
  html: "xml", svg: "xml", svelte: "xml", vue: "xml",
  yml: "yaml",
  text: "text", txt: "text", plain: "text", plaintext: "text", "plain text": "text", output: "text", log: "text", none: "text",
};

/** Above this many UTF-16 units a named language renders as plain text, so a large body never blocks a render. */
export const CODE_HIGHLIGHT_LIMIT = 50_000;

/**
 * The DS language behind a name or a label (`ts`, `TypeScript` and `tsx` are
 * `typescript`), `text` for a label that means no language, or `undefined` for
 * one the DS does not know.
 */
export function codeLanguage(name: string | undefined): CodeLanguage | "text" | undefined {
  const key = name?.trim().toLowerCase();
  if (!key) return undefined;
  if ((CODE_LANGUAGES as readonly string[]).includes(key)) return key as CodeLanguage;
  return Object.hasOwn(ALIASES, key) ? ALIASES[key] : undefined;
}

/** Leaves a body above the limit plain. */
export function limited(grammar: CodeTokenizer): CodeTokenizer {
  return {
    tokenize: (code) => (code.length > CODE_HIGHLIGHT_LIMIT ? [{ kind: "text", value: code }] : grammar.tokenize(code)),
  };
}

/** The grammars the DS wrote itself. They are small, so they come with every component that highlights. */
export const BUILT_IN_GRAMMARS: Readonly<Partial<Record<CodeLanguage, CodeTokenizer>>> = {
  json: /* @__PURE__ */ limited(jsonCodeGrammar),
  sql: /* @__PURE__ */ limited(sqlCodeGrammar),
};

/**
 * In development, a language the DS does not know says so once instead of
 * silently reading as plain text. A label of several words (`Audit
 * verification`) is a title, so it never warns.
 */
export function warnUnknownLanguage(component: string, language: string | undefined): void {
  if (!language || !/^\S+$/.test(language.trim()) || codeLanguage(language) !== undefined) return;
  warnDevelopment(
    component,
    `does not know the language "${language}", so the code has no highlighting`,
    `Use one of ${CODE_LANGUAGES.join(", ")}, pass a \`grammar\`, or pass \`grammar={false}\` when plain text is intended.`,
  );
}
