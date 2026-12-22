import { CODE_TOKEN_CLASSES, codeTokens } from "../code-block.variants";
import { encodeCode } from "./code-html";
import { resolveCodeGrammar } from "./code-languages";

/** The block a Markdown renderer emits for a fence: `<pre><code class="language-sql">`. */
const BLOCK = /(<pre\b[^>]*>\s*<code\b([^>]*)>)([^<]*)(<\/code>\s*<\/pre>)/gi;
const LANGUAGE = /\bclass\s*=\s*(?:"[^"]*?\blang(?:uage)?-([^\s"]+)[^"]*"|'[^']*?\blang(?:uage)?-([^\s']+)[^']*'|lang(?:uage)?-([^\s>]+))/i;
const NAMED: Readonly<Record<string, string>> = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'", nbsp: " " };

/** The text behind escaped markup, or `undefined` when an entity is not one a Markdown renderer writes. */
function decode(html: string): string | undefined {
  let known = true;
  const text = html.replace(/&(?:#(\d+)|#x([\da-f]+)|([a-z][\da-z]*));/gi, (entity, decimal?: string, hex?: string, name?: string) => {
    if (name) {
      const value = NAMED[name.toLowerCase()];
      if (value === undefined) known = false;
      return value ?? entity;
    }
    const point = decimal ? Number.parseInt(decimal, 10) : Number.parseInt(hex!, 16);
    if (point > 0x10ffff) {
      known = false;
      return entity;
    }
    return String.fromCodePoint(point);
  });
  return known ? text : undefined;
}

/**
 * Highlights the fenced code in rendered HTML: every
 * `<pre><code class="language-…">` becomes the token spans a CodeBlock draws.
 * It is a plain string function, so it runs in a build step, on the server and
 * in the browser with the same result. A block with no language, or one that
 * already holds markup, is left as it is.
 *
 * It does not sanitise: pass HTML that is already safe to render.
 */
export function highlightCodeHtml(html: string, component = "highlightCodeHtml"): string {
  return html.replace(BLOCK, (block, open: string, attributes: string, body: string, close: string) => {
    const match = LANGUAGE.exec(attributes);
    const language = match?.[1] ?? match?.[2] ?? match?.[3];
    const grammar = language ? resolveCodeGrammar(component, language, undefined) : undefined;
    const code = grammar && decode(body);
    if (!grammar || code === undefined) return block;
    const spans = codeTokens(code, grammar).map(({ kind, value }) => {
      const classes = CODE_TOKEN_CLASSES[kind];
      return classes ? `<span data-code-token="${kind}" class="${classes}">${encodeCode(value)}</span>` : encodeCode(value);
    });
    return open + spans.join("") + close;
  });
}
