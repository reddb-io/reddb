import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";
import { LOADING_SPINNER_LABEL_HIDDEN, LOADING_SPINNER_LONE_COMPOUNDS, LOADING_SPINNER_SIZE, LOADING_SPINNER_SLOTS } from "./loading-spinner.variants";

// The spinner's classes come from the arc alone (see loading-spinner.variants),
// so a Card's busy arc and this indicator's default cannot drift apart.
export const loadingIndicator = tv({
  slots: {
    root: LOADING_SPINNER_SLOTS.root,
    spinner: LOADING_SPINNER_SLOTS.spinner,
    track: LOADING_SPINNER_SLOTS.track,
    head: LOADING_SPINNER_SLOTS.head,
    // One dot or bar of `dots` and `bars`. `--reddb-loader-index` offsets its
    // beat so the row ripples. Calm keeps the ripple as a steady, linear
    // opacity step with no hop or stretch.
    beat: "",
    label: "",
  },
  variants: {
    // How the wait is drawn. `spinner`, the default, is the quarter arc;
    // `dots` ripple three dots; `bars` pulse an equaliser; `orbit` circles a
    // dot round the track. Every shape becomes one slow pulse under reduced motion.
    variant: {
      spinner: {},
      dots: {
        spinner: "flex aspect-square items-center justify-between motion-safe:animate-none",
        beat: [
          "size-[26%] rounded-full bg-current",
          "motion-safe:animate-[reddb-loader-dot_calc(var(--reddb-duration-slow)*3*var(--reddb-motion-tempo,1))_var(--reddb-motion-loop-ease,ease-in-out)_calc(var(--reddb-duration-slow)*var(--reddb-loader-index,0)*0.4-var(--reddb-duration-slow)*3)_infinite]",
          "reddb-activity-loop",
        ].join(" "),
      },
      bars: {
        spinner: "flex aspect-square items-center justify-between py-[8%] motion-safe:animate-none",
        beat: [
          "h-full w-[16%] rounded-full bg-current",
          "motion-safe:animate-[reddb-loader-bar_calc(var(--reddb-duration-slow)*2.5*var(--reddb-motion-tempo,1))_var(--reddb-motion-loop-ease,ease-in-out)_calc(var(--reddb-duration-slow)*var(--reddb-loader-index,0)*0.3-var(--reddb-duration-slow)*2.5)_infinite]",
          "reddb-activity-loop",
        ].join(" "),
      },
      // The RedDB field, the file silhouette without the R: the R is the mark,
      // which is never animated (brand TRADEMARK.md and ADR 0008). Its outline
      // draws in neutral ink, a file that could be RedDB but is not yet; then
      // it fills with the brand red from the bottom, holds, and lets go. Calm
      // runs the same loop at a linear pace; reduced motion pulses the filled field.
      // The brand red is the fill of a graphic, not copy: `reddb-mark`.
      field: {
        spinner: "overflow-visible text-primary reddb-mark motion-safe:animate-none",
        track: [
          "fill-none stroke-ink-muted motion-reduce:opacity-0 [stroke-dasharray:100]",
          "motion-safe:animate-[reddb-field-outline_calc(var(--reddb-duration-slow)*6*var(--reddb-motion-tempo,1))_var(--reddb-motion-loop-ease,cubic-bezier(0.65,0,0.35,1))_calc(var(--reddb-duration-slow)*-3.6*var(--reddb-motion-tempo,1))_infinite]",
          "reddb-activity-loop",
        ].join(" "),
        head: [
          "fill-current stroke-none",
          "motion-safe:animate-[reddb-field-fill_calc(var(--reddb-duration-slow)*6*var(--reddb-motion-tempo,1))_var(--reddb-motion-loop-ease,cubic-bezier(0.16,1,0.3,1))_calc(var(--reddb-duration-slow)*-3.6*var(--reddb-motion-tempo,1))_infinite]",
          "reddb-activity-loop",
        ].join(" "),
      },
      orbit: {
        spinner: "motion-safe:animate-[spin_calc(var(--reddb-duration-slow)*3*var(--reddb-motion-tempo,1))_linear_infinite]",
        head: "fill-current stroke-none",
      },
    },
    size: LOADING_SPINNER_SIZE,
    labelHidden: LOADING_SPINNER_LABEL_HIDDEN,
    // A known share of work done. Only the `field` draws it (see below); the
    // other shapes stay indeterminate.
    determinate: { true: {}, false: {} },
  },
  compoundVariants: [
    ...LOADING_SPINNER_LONE_COMPOUNDS,
    // A determinate field holds its outline in the muted ink and fills with
    // the brand red from the bottom up to `--reddb-field-fill`, the counted
    // reading, or `--reddb-field-value` before it counts. The loop stops, and
    // reduced motion does not pulse it: the fill itself is the news.
    {
      variant: "field" as const,
      determinate: true,
      class: {
        spinner: "motion-reduce:animate-none",
        track: "opacity-100 motion-safe:animate-none motion-reduce:opacity-100",
        head: "motion-safe:animate-none [clip-path:inset(calc((1_-_var(--reddb-field-fill,var(--reddb-field-value,0)))*100%)_0_0_0)]",
      },
    },
  ],
  defaultVariants: { size: "md", labelHidden: false, variant: "spinner", determinate: false },
}, typeRoleMerge);

export type LoadingIndicatorVariants = VariantProps<typeof loadingIndicator>;
export type LoadingIndicatorSize = NonNullable<LoadingIndicatorVariants["size"]>;
export const LOADING_INDICATOR_SIZES = ["sm", "md", "lg"] as const satisfies readonly LoadingIndicatorSize[];
/** How the wait is drawn: `spinner` (default), `dots`, `bars`, `orbit` or the RedDB `field`. */
export type LoadingIndicatorVariant = NonNullable<LoadingIndicatorVariants["variant"]>;
export const LOADING_INDICATOR_VARIANTS = ["spinner", "dots", "bars", "orbit", "field"] as const satisfies readonly LoadingIndicatorVariant[];
/** How many dots or bars a beat variant draws. */
export const LOADING_INDICATOR_BEATS = { dots: 3, bars: 4 } as const;
/** The RedDB field in a 100-unit box: the brand's file silhouette, cut at 58 across and 38 down. */
export const LOADING_INDICATOR_FIELD = "M0 0 H58 L100 38 V100 H0 Z";
