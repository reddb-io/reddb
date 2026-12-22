import { codeLanguage, encodeCode, type CodeTokenizer } from "@reddb-io/design-system/base";
import type { CodeFieldToken } from "./code-field";

const PLAIN_CODE: CodeTokenizer = { tokenize: (value) => [{ kind: "text", value }] };

/**
 * What a field paints its language with. A known language without colours, because they are still loading or
 * the text is long, is plain code: its braces are not read as unresolved variables.
 */
export function fieldSyntax(language: string | undefined, grammar: CodeTokenizer | undefined): CodeTokenizer | undefined {
  return grammar ?? ((codeLanguage(language) ?? "text") === "text" ? undefined : PLAIN_CODE);
}

/** Keep the server's token spans intact during hydration. All grammar-supplied text and attributes are escaped. */
export function codeFieldHtml(tokens: readonly CodeFieldToken[], tokenClass: (kind: string, state?: string) => string): string {
  return tokens.map(({ kind, state, value }) => {
    const stateAttribute = state === undefined ? "" : ' data-token-state="' + encodeCode(state) + '"';
    const classes = encodeCode(String(tokenClass(kind, state)));
    return '<span data-code-token="" data-token-kind="' + encodeCode(kind) + '"' + stateAttribute + ' class="' + classes + '">' +
      encodeCode(value).replace(/\r/g, "&#13;") + "</span>";
  }).join("");
}
