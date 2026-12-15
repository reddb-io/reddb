// One size scale for controls (ADR 0026, ADR 0054): a group of controls in
// one row — a Toolbar, a ControlGroup, a SectionHeading's actions, an
// explorer's toolbar — provides its size, and every control inside resolves
// to it unless the control names its own.

export const CONTROL_SIZES = ["sm", "md", "lg"] as const;
export type ControlSize = (typeof CONTROL_SIZES)[number];

/** The context key both adapters use to provide a group's size. */
export const CONTROL_SIZE_CONTEXT = Symbol.for("reddb.control-size");

/** A control's size: its own, else its group's, else `md`. */
export function resolveControlSize(own?: ControlSize, group?: ControlSize, fallback: ControlSize = "md"): ControlSize {
  return own ?? group ?? fallback;
}
