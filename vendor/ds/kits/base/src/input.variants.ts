// Input's public appearance seam. Input itself owns only the native element
// and forwarding behavior; this function is where a consumer composes or
// extends the canonical appearance without copying that behavior.

import { inputSpec } from "./input.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const input = tv({
  // The Spec owns the row, the edge, the radius and every size's height
  // floor and inline inset; the web keeps the fill, the editable type role
  // and the states.
  extend: inputSpec,
  base: [
    "text-foreground",
    "placeholder:text-ink-muted",
    "focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
    "aria-invalid:border-feedback-danger-border",
    "disabled:cursor-not-allowed disabled:opacity-50",
  ].join(" "),
  variants: {
    // `outline` is the everyday field on the page ground. `filled` is the
    // quiet one for a dense tool: a muted fill and a subtle edge, and the
    // bright edge returns only under the pointer or with focus.
    variant: {
      outline: "bg-background",
      filled: "bg-muted hover:border-control-edge focus-visible:border-control-edge",
    },
    // The same eight steps as Button, so a field and the action beside it
    // share one control height at every Density stop. The component calls it
    // `size` too; the native attribute is reached as `htmlSize`.
    size: {
      "3xs": "h-[var(--reddb-spatial-control-height-3xs)] text-editable-sm",
      "2xs": "h-[var(--reddb-spatial-control-height-2xs)] text-editable-sm",
      xs: "h-[var(--reddb-spatial-control-height-xs)] text-editable-sm",
      sm: "h-[var(--reddb-spatial-control-height-sm)] text-editable-sm",
      md: "h-[var(--reddb-spatial-control-height-md)] text-editable-md",
      lg: "h-[var(--reddb-spatial-control-height-lg)] text-editable-lg",
      xl: "h-[var(--reddb-spatial-control-height-xl)] text-editable-lg",
      "2xl": "h-[var(--reddb-spatial-control-height-2xl)] text-editable-lg",
    },
    // `mono` writes the field in the Code role's family, for a URL, a key or
    // a query. Only the family moves: the size step keeps its height, inset
    // and editable text size, so a touch device still gets 16px and a mono
    // field stays level with its neighbours.
    mono: {
      true: "font-code",
      false: "",
    },
    // `flush` (the Spec: no inline inset, edge or ground at rest) pulls the
    // hairline edge outside the column, so the text starts on it, and brings
    // the edge back under the pointer and with focus, beside the focus ring.
    flush: {
      true: "-mx-px hover:border-control-edge focus-visible:border-control-edge",
      false: "",
    },
  },
  // The resting ground is the Spec's: a flush field has none, whatever its emphasis.
  compoundVariants: [
    { flush: true, variant: "outline", class: "bg-transparent" },
    { flush: true, variant: "filled", class: "bg-transparent" },
  ],
  defaultVariants: { size: "md", variant: "outline", mono: false, flush: false },
}, typeRoleMerge);

export type InputVariants = VariantProps<typeof input>;
export type InputSize = NonNullable<InputVariants["size"]>;
export type InputVariant = NonNullable<InputVariants["variant"]>;
export const INPUT_VARIANTS = ["outline", "filled"] as const satisfies readonly InputVariant[];
export const INPUT_SIZES = ["3xs", "2xs", "xs", "sm", "md", "lg", "xl", "2xl"] as const satisfies readonly InputSize[];
