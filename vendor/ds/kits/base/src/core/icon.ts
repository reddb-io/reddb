/**
 * Icon sizes shared by native adapters. `xs` is the caption glyph, the size an
 * xs Badge or tag pairs with; `sm`/`md`/`lg` are Density-owned, for a glyph
 * alone in a control; `text` follows the label it sits beside, reading the
 * glyph size `glyphLabel` sets, or `1em` outside one.
 */
export const ICON_SIZES = ["xs", "sm", "md", "lg", "text"] as const;
export type IconSize = (typeof ICON_SIZES)[number];
/** Glyphs available by name without installing an icon package. */
export const BUILTIN_ICON_NAMES = [
  "menu",
  "chevron-down",
  "arrow-left-from-line",
  "arrow-right-from-line",
  "x",
  "maximize",
  "restore",
  "mic",
  "eye",
  "pencil",
  "check",
  "copy",
  "trash",
  "plus",
  "refresh",
  "external-link",
  "search",
  "funnel",
  "funnel-x",
  "window-minimize",
  "window-maximize",
  "window-restore",
  "send",
  "home",
  "folder",
  "settings",
  "chevron-left",
  "chevron-right",
  "chevron-up",
  "code",
  "database",
  "play",
  "plug",
  "loader",
  "sliders-horizontal",
  // A Callout's marks: a note, a warning and a caution.
  "info",
  "triangle-alert",
  "circle-alert",
  // A Rating's stops, open and filled, and the row and drag marks of a table or tree.
  "star",
  "star-filled",
  "ellipsis",
  "grip-vertical",
  // Arrows in sans copy (a range, a flow, a trend): Space Grotesk draws no →.
  "arrow-right",
  "arrow-up",
  "arrow-down",
] as const;
export type BuiltinIconName = (typeof BUILTIN_ICON_NAMES)[number];
/** Semantic ink roles accepted by Icon. */
export const ICON_COLORS = ["current", "foreground", "ink-muted", "primary", "on-primary", "feedback-danger-foreground", "feedback-success-foreground", "feedback-warning-foreground", "feedback-info-foreground"] as const;
export type IconColor = (typeof ICON_COLORS)[number];
/** Resolve a semantic role to the CSS color the glyph strokes with. */
export function iconColor(role: IconColor): string {
  return role === "current" ? "currentColor" : `var(--reddb-color-${role})`;
}
/** Density controls glyph dimensions independently of the control hit area. */
export function iconDimension(size: IconSize): string {
  if (size === "text") return "var(--reddb-glyph-size, 1em)";
  if (size === "xs") return "var(--reddb-type-caption-glyph-size)";
  return `var(--reddb-spatial-icon-size-${size})`;
}
