import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

// The default stroke leaves 28/36 of the diameter for the value. Four
// font sizes leave just over 3em inside for a tabular "100%". Size the
// ring before a reading arrives so loading never shifts its neighbours.
// A caller's explicit diameter still overrides the utility on both axes.
const SIZE = {
  sm: {
    root: "size-[max(var(--reddb-spatial-control-height-sm)*2,var(--reddb-type-caption-font-size)*4)]",
    value: "text-caption",
  },
  md: {
    root: "size-[max(var(--reddb-spatial-control-height-md)*2,var(--reddb-type-label-font-size)*4)]",
    value: "text-label",
  },
  lg: {
    root: "size-[max(var(--reddb-spatial-control-height-lg)*2.4,var(--reddb-type-body-font-size)*4)]",
    value: "text-body",
  },
} as const;

export const radialProgress = tv({
  slots: {
    root: "relative inline-grid shrink-0 place-items-center text-foreground",
    svg: "size-full -rotate-90",
    track: "fill-none stroke-muted",
    indicator:
      "fill-none transition-[stroke-dashoffset] duration-[var(--reddb-motion-slide-duration)] motion-reduce:transition-none",
    value: "absolute inset-0 flex items-center justify-center font-medium numeric",
  },
  variants: {
    size: SIZE,
    // What the progress means: ink unless a tone is given, as Meter.
    tone: {
      neutral: { indicator: "stroke-foreground" },
      info: { indicator: "stroke-feedback-info-foreground" },
      success: { indicator: "stroke-feedback-success-foreground" },
      warning: { indicator: "stroke-feedback-warning-foreground" },
      danger: { indicator: "stroke-feedback-danger-foreground" },
    },
    indeterminate: {
      true: { svg: "motion-safe:animate-spin reddb-activity-loop motion-reduce:animate-pulse", value: "sr-only" },
      false: { svg: "", value: "" },
    },
  },
  defaultVariants: { size: "md", tone: "neutral", indeterminate: false },
}, typeRoleMerge);

export type RadialProgressVariants = VariantProps<typeof radialProgress>;
export type RadialProgressSize = NonNullable<RadialProgressVariants["size"]>;
export const RADIAL_PROGRESS_SIZES = Object.keys(SIZE) as readonly RadialProgressSize[];
