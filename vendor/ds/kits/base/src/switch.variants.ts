// Switch's optional appearance seam. The native checkbox supplies binary and
// form semantics; the moving thumb makes that state visible without color.

import { switchSpec } from "./switch.spec-recipe";
import { tv, type VariantProps } from "./tv";

// The Spec (switch.spec.json) owns the control-height, fully rounded target;
// the track and thumb are its pseudo-elements, drawn here.
export const switchControl = tv({
  extend: switchSpec,
  base: [
    "relative h-[var(--reddb-spatial-control-height-sm)] w-[max(var(--reddb-spatial-target-min),calc(var(--reddb-spatial-switch-track-height)*1.75))] shrink-0 appearance-none",
    "cursor-pointer rounded-full border-0 bg-transparent",
    "after:pointer-events-none after:absolute after:start-1/2 after:top-1/2 after:-translate-x-1/2 after:-translate-y-1/2 rtl:after:translate-x-1/2",
    "after:h-[var(--reddb-spatial-switch-track-height)] after:w-[calc(var(--reddb-spatial-switch-track-height)*1.75)] after:rounded-full after:border after:border-control-edge after:bg-muted checked:after:bg-primary enabled:hover:after:border-foreground enabled:checked:hover:after:bg-primary-active",
    "before:pointer-events-none before:absolute before:z-[var(--reddb-layer-raised)] before:top-1/2 before:-translate-y-1/2 before:start-[calc(50%-var(--reddb-spatial-switch-track-height)*0.875+(var(--reddb-spatial-switch-track-height)-var(--reddb-spatial-switch-thumb-size))*0.5)]",
    "before:h-[var(--reddb-spatial-switch-thumb-size)] before:aspect-square before:rounded-full before:bg-ink-muted checked:before:bg-on-primary before:transition-[translate,scale] before:[transition-duration:calc(var(--reddb-motion-settle-duration)*var(--reddb-motion-tempo,1)),calc(var(--reddb-motion-pop-duration)*var(--reddb-motion-tempo,1))] before:[transition-timing-function:var(--reddb-motion-settle),var(--reddb-motion-pop)] checked:before:translate-x-[calc(var(--reddb-spatial-switch-track-height)*0.75)] rtl:checked:before:-translate-x-[calc(var(--reddb-spatial-switch-track-height)*0.75)]",
    // Held, the thumb stretches toward where it will go: four times the press
    // compression, so 12% wider at tactile, 20% at playful, none at calm. The
    // thumb travels on the settle spring and stretches in place on the pop spring.
    "before:origin-left checked:before:origin-right rtl:before:origin-right rtl:checked:before:origin-left",
    "enabled:active:before:scale-x-[calc(1+(1-var(--reddb-motion-press-scale))*4)]",
    "motion-reduce:before:transition-none",
    "focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
    "aria-invalid:after:border-feedback-danger-border disabled:cursor-not-allowed disabled:opacity-50",
  ].join(" "),
});

export type SwitchVariants = VariantProps<typeof switchControl>;
