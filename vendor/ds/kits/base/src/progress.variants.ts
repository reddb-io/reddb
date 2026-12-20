import { progressSpec } from "./progress.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";
import { MEASURE_TONE_FILL } from "./meter.variants";

export const progress = tv({
  // The Spec owns the track: its thickness, radius and muted colour, drawn
  // the same in GPUI. The web keeps the fill, its tones and the sweep.
  extend: progressSpec,
  slots: {
    root: "w-full",
    summary: "mb-[var(--reddb-spatial-gap-sm)] flex items-center justify-between gap-[var(--reddb-spatial-gap-md)]",
    label: "text-label font-regular text-foreground",
    value: "text-label text-foreground",
    track: "",
    indicator: "h-full rounded-full transition-[width] duration-[var(--reddb-motion-slide-duration)] motion-reduce:transition-none",
  },
  variants: {
    // What the work's progress means: ink unless a tone is given.
    tone: {
      neutral: { indicator: MEASURE_TONE_FILL.neutral },
      info: { indicator: MEASURE_TONE_FILL.info },
      success: { indicator: MEASURE_TONE_FILL.success },
      warning: { indicator: MEASURE_TONE_FILL.warning },
      danger: { indicator: MEASURE_TONE_FILL.danger },
    },
    indeterminate: {
      // A third of the track sweeps across and stretches as it goes. Calm
      // sweeps it at one constant speed without stretching; reduced motion
      // pulses it in place.
      true: {
        indicator: [
          "w-1/3 motion-safe:animate-[reddb-progress-sweep_calc(var(--reddb-duration-slow)*4*var(--reddb-motion-tempo,1))_var(--reddb-motion-loop-ease,cubic-bezier(0.65,0,0.35,1))_calc(var(--reddb-duration-slow)*-1.6*var(--reddb-motion-tempo,1))_infinite]",
          "motion-reduce:translate-x-full motion-reduce:animate-pulse reddb-activity-loop",
        ].join(" "),
      },
      false: { indicator: "" },
    },
  },
  defaultVariants: { tone: "neutral", indeterminate: false },
}, typeRoleMerge);

export type ProgressVariants = VariantProps<typeof progress>;
