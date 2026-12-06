// Overflow recipes (ADR 0053): the named text and row policies as classes.
import { tv, type VariantProps } from "tailwind-variants";

/**
 * Text: `wrap` breaks between words and inside one only when it alone is wider
 * than the box; `truncate` clamps to 1–3 lines with an ellipsis (the caller
 * keeps the full text as the accessible name or title); `anywhere` is for
 * opaque tokens only — secrets, hashes, IDs, URLs, code.
 */
export const textOverflow = tv({
  base: "min-w-0",
  variants: {
    policy: {
      wrap: "wrap-break-word",
      truncate: "",
      anywhere: "wrap-anywhere",
    },
    lines: { 1: "", 2: "", 3: "" },
  },
  compoundVariants: [
    { policy: "truncate", lines: 1, class: "truncate" },
    { policy: "truncate", lines: 2, class: "line-clamp-2 wrap-break-word" },
    { policy: "truncate", lines: 3, class: "line-clamp-3 wrap-break-word" },
  ],
  defaultVariants: { policy: "wrap", lines: 1 },
});

/**
 * Rows: `wrap` adds lines and keeps each item whole; `scroll` keeps one line
 * that scrolls inside its own contour (focus rings drawn inside the item);
 * `collapse` keeps one line and leaves the items past the fit to a "More"
 * control, which the adapter measures with `fitCount`. A collapsing root takes
 * the full width its container gives it, so its own width never follows the
 * items it is deciding to hide.
 */
export const rowOverflow = tv({
  slots: {
    root: "flex min-w-0 max-w-full",
    item: "shrink-0",
    more: "shrink-0",
  },
  variants: {
    policy: {
      wrap: { root: "flex-wrap", item: "max-w-full" },
      scroll: {
        root: "flex-nowrap overflow-x-auto overscroll-x-contain [scrollbar-width:thin]",
        item: "whitespace-nowrap focus-visible:-outline-offset-2",
      },
      collapse: { root: "w-full flex-nowrap overflow-hidden", item: "whitespace-nowrap" },
    },
  },
  defaultVariants: { policy: "wrap" },
});

export type TextOverflowVariants = VariantProps<typeof textOverflow>;
export type RowOverflowVariants = VariantProps<typeof rowOverflow>;
