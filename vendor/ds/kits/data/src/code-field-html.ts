import { encodeCode } from "@reddb-io/design-system/base";
import type { CodeFieldToken } from "./code-field";

/** Keep the server's token spans intact during hydration. All grammar-supplied text and attributes are escaped. */
export function codeFieldHtml(tokens: readonly CodeFieldToken[], tokenClass: (kind: string, state?: string) => string): string {
  return tokens.map(({ kind, state, value }) => {
    const stateAttribute = state === undefined ? "" : ' data-token-state="' + encodeCode(state) + '"';
    const classes = encodeCode(String(tokenClass(kind, state)));
    return '<span data-code-token="" data-token-kind="' + encodeCode(kind) + '"' + stateAttribute + ' class="' + classes + '">' +
      encodeCode(value).replace(/\r/g, "&#13;") + "</span>";
  }).join("");
}
