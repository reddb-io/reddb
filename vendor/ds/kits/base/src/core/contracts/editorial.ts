import type { Tone } from "../../tone";

export type HighlightVariant = "underline" | "mark" | "strong";

export interface HighlightContract {
  /** Emphasis on the baseline, a marker fill, or bold text in the chosen ink. */
  variant?: HighlightVariant;
  /** Semantic colour. Defaults to info for underline, warning for mark and neutral for strong. */
  tone?: Tone;
}

export interface BlockquoteContract {
  /** Visible credit below the quotation, outside the quoted text. */
  attribution?: string;
  /** Source URL for the native blockquote citation. */
  cite?: string;
  /** Colour of the leading rule. Defaults to neutral. */
  tone?: Tone;
}

export interface CalloutContract {
  /** Note, tip, important information, warning or caution. Defaults to neutral. */
  tone?: Tone;
  /** Localized heading. Omit to use the English heading for the tone. */
  title?: string;
  /** Show a decorative symbol beside the title. Defaults to true. */
  icon?: boolean;
  /** Draw a tinted background behind the note. Defaults to true. */
  filled?: boolean;
  /** Draw the leading rule. Defaults to true. */
  rule?: boolean;
  /** Let the reader toggle the body. Defaults to false. */
  collapsible?: boolean;
  /** Expansion of a collapsible note. Omit for local state, initially closed. */
  open?: boolean;
}

export const CALLOUT_LABELS = {
  neutral: { title: "Note", symbol: "ⓘ" },
  success: { title: "Tip", symbol: "✓" },
  info: { title: "Important", symbol: "ⓘ" },
  warning: { title: "Warning", symbol: "⚠" },
  danger: { title: "Caution", symbol: "!" },
} as const satisfies Record<Tone, { title: string; symbol: string }>;

export function highlightTone(variant: HighlightVariant): Tone {
  return variant === "mark" ? "warning" : variant === "strong" ? "neutral" : "info";
}
