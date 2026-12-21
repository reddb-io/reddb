import { codeBlockSpec } from "./code-block.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const codeBlock = tv({
  // The Spec owns the frame (radius, muted edge, no ground), the toolbar's row,
  // rule and insets, the language's role and the code's inset and type, so a
  // block is the same height on web and GPUI. The web keeps scrolling, focus
  // and the gutter.
  extend: codeBlockSpec,
  slots: {
    // The root does not clip: an overflowing pre draws the canonical focus
    // ring 2px outside itself (wave 5A), and clipping would cut it off.
    root: "min-w-0 [contain:inline-size]",
    toolbar: "",
    language: "min-w-0 truncate",
    // Its own panel is the root: the pre states no edge or ground, so a
    // document around it (Prose) cannot add a second one.
    // While it overflows it is a focusable region (wave 5A) with the ink ring.
    // Its bottom corners follow the panel's, so its scrollbar stays inside.
    pre: [
      "m-0 overflow-x-auto rounded-t-none rounded-b-lg border-0 bg-transparent",
      "focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
    ].join(" "),
    // Decorative line numbers in the faint ink, so the code reads first; the
    // code role's line height keeps each number level with its line. A muted
    // rule closes the gutter into its own column, gap-md either side of it.
    gutter: "select-none pr-[var(--reddb-spatial-gap-md)] mr-[var(--reddb-spatial-gap-md)] border-r border-muted text-right text-code text-ink-faint",
    // A search match takes the Highlight's mark fill; the current one is also bold over
    // a warning underline, the same as GPUI.
    match: "rounded-sm bg-feedback-warning-surface text-foreground",
    current: "font-bold underline decoration-2 decoration-[var(--reddb-color-feedback-warning-foreground)] underline-offset-2",
    // The code role's own line height (the same pitch as GPUI's code row).
    code: "block whitespace-pre",
  },
  variants: {
    // Flush: the Spec drops the frame, the radius and the code's inset, for
    // code that fills a well whose ground, edges and inset are already drawn
    // (a response pane), so the gutter starts on the well's content edge; the
    // pre squares its corners with it. The toolbar keeps its rule.
    flush: {
      true: { pre: "rounded-none" },
      false: {},
    },
    // Toolbar off: no language and no copy Button, for a pane that already
    // offers copy beside the code. The pre then takes the panel's top corners.
    toolbar: {
      true: {},
      false: { pre: "rounded-t-lg" },
    },
  },
  compoundVariants: [{ flush: true, toolbar: false, class: { pre: "rounded-none" } }],
  defaultVariants: { flush: false, toolbar: true },
}, typeRoleMerge);

export type CodeBlockVariants = VariantProps<typeof codeBlock>;

/** One span of highlighted source: its exact text and the grammar's kind for it. */
export interface CodeToken {
  /** Grammar-owned kind; `keyword`, `type`, `function`, `string`, `number` and `comment` have a role, the rest read as text. */
  kind: string;
  /** Exact source text of the span; the spans concatenate back to the code. */
  value: string;
}

/**
 * A synchronous tokenizer. It runs wherever the CodeBlock renders — on the
 * server too — so the highlighted spans are in the prerendered HTML and
 * hydration adopts them instead of repainting the block. The Data Kit's
 * `CodeFieldGrammar` satisfies it, so one grammar highlights both.
 */
export interface CodeTokenizer {
  tokenize(code: string): readonly CodeToken[];
}

/**
 * Token kinds with a Syntax Role (`--reddb-color-syntax-<role>`, held to 4.5:1
 * on every ground in every Theme); every other kind keeps the block's
 * foreground. A grammar names its kinds with these roles and never restyles
 * them. GPUI's `SyntaxKind` paints the same roles.
 */
export const CODE_TOKEN_CLASSES: Readonly<Record<string, string>> = {
  keyword: "text-syntax-keyword font-semibold",
  type: "text-syntax-type",
  function: "text-syntax-function",
  string: "text-syntax-string",
  number: "text-syntax-number",
  comment: "text-syntax-comment italic",
};

/** A half-open span of the code, in UTF-16 offsets: `start` inclusive, `end` exclusive. */
export interface CodeRange {
  start: number;
  end: number;
}

/**
 * Every match of `query` in `code`, in order and never overlapping: a literal search where
 * ASCII letters ignore case, the same as GPUI's `code_matches`. An empty query matches nothing.
 */
export function codeMatchRanges(code: string, query: string): CodeRange[] {
  if (!query) return [];
  const fold = (text: string) => text.replace(/[A-Z]/g, (letter) => letter.toLowerCase());
  const hay = fold(code), needle = fold(query);
  const found: CodeRange[] = [];
  for (let at = hay.indexOf(needle); at >= 0; at = hay.indexOf(needle, at + needle.length)) {
    found.push({ start: at, end: at + needle.length });
  }
  return found;
}

/** A token, or part of one, with the search match it falls in: its index, and whether it is current. */
export interface MarkedCodeToken extends CodeToken {
  match?: number;
  current?: boolean;
}

/** Splits the tokens at the match edges, so each part is wholly inside one match or outside every one. */
export function markCodeTokens(
  tokens: readonly CodeToken[],
  ranges: readonly CodeRange[],
  current?: number,
): MarkedCodeToken[] {
  if (!ranges.length) return [...tokens];
  const marked: MarkedCodeToken[] = [];
  let offset = 0, next = 0;
  for (const token of tokens) {
    const end = offset + token.value.length;
    let at = offset;
    while (at < end) {
      while (next < ranges.length && ranges[next]!.end <= at) next++;
      const range = ranges[next];
      if (!range || range.start >= end) {
        marked.push({ kind: token.kind, value: token.value.slice(at - offset) });
        break;
      }
      if (range.start > at) {
        marked.push({ kind: token.kind, value: token.value.slice(at - offset, range.start - offset) });
        at = range.start;
      }
      const stop = Math.min(range.end, end);
      marked.push({ kind: token.kind, value: token.value.slice(at - offset, stop - offset), match: next, current: next === current });
      at = stop;
    }
    offset = end;
  }
  return marked;
}

/** The tokens, or the whole code as one text token when they would not reproduce it. */
export function codeTokens(code: string, tokenizer?: CodeTokenizer): readonly CodeToken[] {
  if (!tokenizer) return [{ kind: "text", value: code }];
  const tokens = tokenizer.tokenize(code);
  // A grammar that drops or rewrites text would show something other than what
  // the copy button copies; the exact source wins.
  return tokens.map((token) => token.value).join("") === code ? tokens : [{ kind: "text", value: code }];
}
