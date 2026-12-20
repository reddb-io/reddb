// StatusBar's styling. The Spec (packages/catalogue/specs/app/status-bar.spec.json)
// owns the geometry and the four sizes, so GPUI draws the same strip; this
// module adds the web-only edges: the top border that separates the bar from
// the window above it, truncation, and the status mark's colours.
//
// A tone colours only the mark, never the words: a status bar is read at a
// glance, and secondary ink on the sunken surface keeps every reading at the
// same weight until one of them has something to say.

import type { ControlSize, Tone } from "@reddb-io/design-system/base/recipes";
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { statusBarSpec } from "./status-bar.spec-recipe";

// The marks are StatusIndicator's and NodeBadge's: the role's text-grade stop
// ringed by its edge stop, so each holds 3:1 on every ground.
const MARK = {
  neutral: "border-control-edge bg-ink-muted",
  info: "border-[var(--reddb-color-feedback-info-border)] bg-[var(--reddb-color-feedback-info-foreground)]",
  success:
    "border-[var(--reddb-color-feedback-success-border)] bg-[var(--reddb-color-feedback-success-foreground)]",
  warning:
    "border-[var(--reddb-color-feedback-warning-border)] bg-[var(--reddb-color-feedback-warning-foreground)]",
  danger:
    "border-[var(--reddb-color-feedback-danger-border)] bg-[var(--reddb-color-feedback-danger-foreground)]",
} as const satisfies Record<Tone, string>;

export const statusBar = tv({
  extend: statusBarSpec,
  slots: {
    root: "border-t border-muted",
    group: "",
    // The end group never pushes the start group off the bar; both truncate.
    item: "min-w-0 whitespace-nowrap",
    text: "truncate",
    mark: "size-2 shrink-0 rounded-full border",
    // A ToggleGroup or IconButton at the bar's end: it keeps its size and never truncates.
    control: "shrink-0",
  },
  variants: {
    tone: {
      neutral: { mark: MARK.neutral },
      info: { mark: MARK.info },
      success: { mark: MARK.success },
      warning: { mark: MARK.warning },
      danger: { mark: MARK.danger },
    },
    // A reading that is on — a pressed filter, an active mode — wears the
    // selection language (DESIGN.md, "Interactive states"): the selected
    // surface and full-weight ink. A pressable reading gets it from
    // quietControl; this is the same look for one that is only a reading.
    selected: {
      true: { item: "bg-state-selected font-medium text-foreground" },
      false: { item: "" },
    },
  },
  defaultVariants: { size: "sm", selected: false },
}, typeRoleMerge);

export type StatusBarVariants = VariantProps<typeof statusBar>;
export type StatusBarSize = NonNullable<StatusBarVariants["size"]>;

export const STATUS_BAR_SIZES = ["xs", "sm", "md", "lg"] as const satisfies readonly StatusBarSize[];

/**
 * The control step a bar gives the ToggleGroup or IconButton in its control
 * slots: one step below the bar's own height, so a control sits inside the
 * strip with air around it. The default `sm` bar holds `xs` controls.
 */
export const STATUS_BAR_CONTROL_SIZE = {
  xs: "2xs",
  sm: "xs",
  md: "sm",
  lg: "md",
} as const satisfies Record<StatusBarSize, ControlSize>;
