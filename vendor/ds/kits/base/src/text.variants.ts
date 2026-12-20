// Text: running copy in one of the Theme's reading roles.
//
// Body is the reading role; caption is the smaller, supporting one. Size, line
// height, tracking and weight are the role's, so Application reads at 14px,
// Marketing at 18px and a document at 16px with no prop changing.
import { TEXT_SPEC_INK_OPTIONS, TEXT_SPEC_ROLE_OPTIONS, textSpec } from "./text.spec-recipe";
import { TONES } from "./tone";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

// The reading roles and the inks are the Spec's (text.spec.json). `ink` is
// foreground or the secondary reading role (`ink-muted`, never the `muted`
// surface). It is `ink`, not `tone`: `tone` is the semantic vocabulary.
//
// `tone` sets copy in a status ink and wins over `ink`: the AA text ink a
// Badge or Alert sets its copy in (`feedback-<tone>-foreground`, never the
// fill), `foreground` for neutral, and the accent copy ink for
// `highlight`, the one categorical accent a reading may carry (a cache hit).
// Each holds 4.5:1 on every ground in every Theme and Color Scheme.
// The inks sit in compound variants, which follow every variant's classes, so
// the tone's colour is the one tailwind-merge keeps over the Spec's `ink`.
const TONE_INKS = {
  neutral: "text-foreground",
  info: "text-feedback-info-foreground",
  success: "text-feedback-success-foreground",
  warning: "text-feedback-warning-foreground",
  danger: "text-feedback-danger-foreground",
  highlight: "text-accent-copy",
} as const satisfies Record<TextTone, string>;
export const text = tv(
  {
    extend: textSpec,
    variants: {
      tone: { neutral: "", info: "", success: "", warning: "", danger: "", highlight: "" },
    },
    compoundVariants: Object.entries(TONE_INKS).map(([tone, ink]) => ({
      tone: tone as keyof typeof TONE_INKS,
      class: ink,
    })),
  },
  typeRoleMerge,
);

export type TextVariants = VariantProps<typeof text>;
export type TextRole = NonNullable<TextVariants["role"]>;
export type TextInk = NonNullable<TextVariants["ink"]>;
export const TEXT_ROLES = [...TEXT_SPEC_ROLE_OPTIONS] as readonly TextRole[];
export const TEXT_INKS = [...TEXT_SPEC_INK_OPTIONS] as readonly TextInk[];
/** The status inks Text accepts: the tone vocabulary plus `highlight`. */
export const TEXT_TONES = [...TONES, "highlight"] as const;
export type TextTone = (typeof TEXT_TONES)[number];
/** The elements Text may render: block copy, an inline run, or fine print. */
export const TEXT_ELEMENTS = ["p", "span", "div", "small"] as const;
export type TextElement = (typeof TEXT_ELEMENTS)[number];

/** A caption supports what it sits under, so it reads muted unless told otherwise. */
export function defaultTextInk(role: TextRole): TextInk {
  return role === "caption" ? "muted" : "default";
}
