// Slider's token-only appearance seam; native range semantics stay in the component.
//
// A native range paints itself (`appearance: auto`): a UA rail and thumb that
// ignore Density, the scheme and the GPUI Kit. The input is therefore the
// pointer and keyboard target only, transparent, with a thumb the size of the
// drawn one so the pointer maps to the same value; the spans after it draw the
// Slider from its Spec (the rail, the fill, the thumb) and follow its state
// through `peer-*`, exactly as the GPUI Slider draws the same Spec. Forced
// colors repaint backgrounds, so there the drawing steps aside and the
// platform's own range comes back, with its focus outline.

import { sliderSpec } from "./slider.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const slider = tv({
  // The Spec owns the rail's thickness and colour, the fill, the thumb's size
  // and colour, and the readout; the web keeps the stacking, the travel and
  // the motion.
  extend: sliderSpec,
  slots: {
    root: "grid min-w-0 gap-[var(--reddb-spatial-gap-sm)]",
    // The range, the drawing and the grab bubble, stacked in one cell.
    // `--reddb-slider-fraction` is the value between min (0) and max (1).
    track: "relative grid min-w-0 items-center",
    control: [
      "peer col-start-1 row-start-1 m-0 h-[var(--reddb-spatial-control-height-sm)] w-full cursor-pointer appearance-none bg-transparent opacity-0",
      "[&::-webkit-slider-thumb]:size-[var(--reddb-spatial-icon-size-md)] [&::-webkit-slider-thumb]:appearance-none",
      "[&::-moz-range-thumb]:size-[var(--reddb-spatial-icon-size-md)] [&::-moz-range-thumb]:border-0",
      "focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
      "disabled:cursor-not-allowed forced-colors:appearance-auto forced-colors:opacity-100",
    ].join(" "),
    // The thumb's centre travels from half a thumb in to half a thumb short of
    // the end, so the rail runs between those two centres, as in GPUI.
    rail: "pointer-events-none col-start-1 row-start-1 w-auto mx-[calc(var(--reddb-spatial-icon-size-md)/2)] peer-disabled:opacity-50 forced-colors:hidden",
    fill: "block w-[calc(var(--reddb-slider-fraction,0)*100%)]",
    // Under the pointer the thumb grows by the level about its own centre and
    // glows in the primary at the level's glow × 1.4, at most 60%, so calm has
    // none, exactly as in GPUI; focused from the keyboard it wears the focus ring.
    thumb: [
      "pointer-events-none col-start-1 row-start-1 justify-self-start ms-[calc(var(--reddb-slider-fraction,0)*(100%-var(--reddb-spatial-icon-size-md)))]",
      // It grows in place, on the pop spring.
      "transition-[transform,box-shadow] duration-[calc(var(--reddb-motion-pop-duration)*var(--reddb-motion-tempo,1))] ease-[var(--reddb-motion-pop)]",
      "peer-[:enabled:hover]:[transform:var(--reddb-motion-range-hover)] peer-[:enabled:active]:[transform:var(--reddb-motion-range-active)]",
      "peer-[:enabled:hover]:shadow-[0_0_0_2px_color-mix(in_srgb,var(--reddb-color-primary)_min(calc(var(--reddb-motion-glow-opacity,0)*140%),60%),transparent)]",
      "peer-[:enabled:active]:shadow-[0_0_0_3px_color-mix(in_srgb,var(--reddb-color-primary)_min(calc(var(--reddb-motion-glow-opacity,0)*140%),60%),transparent)]",
      "peer-focus-visible:outline-2 peer-focus-visible:outline-offset-2 peer-focus-visible:outline-focus",
      "peer-disabled:opacity-50 forced-colors:hidden",
    ].join(" "),
    // Grabbed or focused from the keyboard, a bubble rises 4px over the thumb
    // and follows it on the settle spring (the travel spring), lagging and
    // catching up like a weight on a string, while it scales in from its foot
    // on the pop spring. It repeats the readout, so assistive tech skips it.
    bubble: [
      "pointer-events-none absolute inset-x-0 bottom-full z-[var(--reddb-layer-raised)] flex",
      "translate-x-[calc(var(--reddb-slider-fraction,0)*(100%-var(--reddb-spatial-icon-size-md)))] translate-y-1 opacity-0",
      "peer-active:translate-y-0 peer-active:opacity-100 peer-focus-visible:translate-y-0 peer-focus-visible:opacity-100",
      "transition-[translate,opacity] duration-[calc(var(--reddb-motion-settle-duration)*var(--reddb-motion-tempo,1))] ease-[var(--reddb-motion-settle)]",
      "peer-disabled:hidden forced-colors:hidden",
    ].join(" "),
    // A thumb-wide anchor: the pill centres on it and may overflow both sides.
    anchor: [
      "flex w-[var(--reddb-spatial-icon-size-md)] justify-center origin-bottom scale-90",
      "[.peer:active~*_&]:scale-100 [.peer:focus-visible~*_&]:scale-100",
      "transition-[scale] duration-[calc(var(--reddb-motion-pop-duration)*var(--reddb-motion-tempo,1))] ease-[var(--reddb-motion-pop)]",
    ].join(" "),
    pill: [
      "mb-[var(--reddb-spatial-gap-sm)] whitespace-nowrap rounded-md px-[var(--reddb-spatial-inset-sm)]",
      "border border-elevation-overlay-border bg-elevation-overlay-surface text-caption numeric text-foreground shadow-elevation-overlay",
    ].join(" "),
  },
}, typeRoleMerge);

export type SliderVariants = VariantProps<typeof slider>;
