import { CODE_TOKEN_CLASSES, type MarkedCodeToken } from "../code-block.variants";

/** Text as markup shows it. */
export const encodeCode = (text: string): string =>
  text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

/** A parser turns a bare carriage return into a newline; the reference keeps it. */
const encodeSource = (text: string) => encodeCode(text).replace(/\r/g, "&#13;");

/**
 * The escaped markup inside a CodeBlock's `<code>`. It is one string in both
 * frameworks, so hydration keeps the server's colours while the browser does
 * not have the language yet.
 */
export function codeBlockHtml(tokens: readonly MarkedCodeToken[], plain: boolean, matchClass: (kind: string, current: boolean) => string | undefined): string {
  if (plain) return tokens.map((token) => encodeSource(token.value)).join("");
  return tokens.map((token) => {
    const matched = token.match !== undefined;
    const classes = matched ? matchClass(token.kind, Boolean(token.current)) : CODE_TOKEN_CLASSES[token.kind];
    const attributes = [
      `data-code-token="${encodeCode(token.kind)}"`,
      matched && `data-code-match="${token.match}"`,
      matched && token.current && 'data-code-match-current=""',
      classes && `class="${encodeCode(classes)}"`,
    ].filter(Boolean).join(" ");
    const tag = matched ? "mark" : "span";
    return `<${tag} ${attributes}>${encodeSource(token.value)}</${tag}>`;
  }).join("");
}
