// One size scale for controls, eight steps from `3xs` to `2xl`: a group of controls in
// one row — a Toolbar, a ControlGroup, a SectionHeading's actions, an
// explorer's toolbar — provides its size, and every control inside resolves
// to it unless the control names its own.

export const CONTROL_SIZES = ["3xs", "2xs", "xs", "sm", "md", "lg", "xl", "2xl"] as const;
export type ControlSize = (typeof CONTROL_SIZES)[number];

/** The three steps a control without the full scale draws: `sm`, `md` and `lg`. */
export type CoreControlSize = "sm" | "md" | "lg";

/**
 * A group's step on a control that draws only `sm`–`lg`, or `xs`–`lg` when
 * `smallest` is `"xs"`: smaller steps take the smallest, larger take `lg`.
 */
export function coreControlSize(size: ControlSize): CoreControlSize;
export function coreControlSize(size: ControlSize, smallest: "xs"): CoreControlSize | "xs";
export function coreControlSize(size: ControlSize, smallest: "xs" | "sm" = "sm"): CoreControlSize | "xs" {
  if (size === "3xs" || size === "2xs") return smallest;
  if (size === "xs") return smallest === "xs" ? "xs" : "sm";
  if (size === "xl" || size === "2xl") return "lg";
  return size;
}

/** The context key both adapters use to provide a group's size. */
export const CONTROL_SIZE_CONTEXT = Symbol.for("reddb.control-size");

/** A control's size: its own, else its group's, else `md`. A field's own size may be `xs`, below the group scale. */
export function resolveControlSize<Own extends string = ControlSize>(own?: Own, group?: ControlSize, fallback: ControlSize = "md"): Own | ControlSize {
  return own ?? group ?? fallback;
}

/** The Button step a field part draws on: an `xs` field's Button is `sm`, narrowed by the field's own classes. */
export function buttonStep(size: ControlSize | "xs"): ControlSize {
  return size === "xs" ? "sm" : size;
}
