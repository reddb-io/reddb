// Global Composition Protocol (ADR 0061).
//
// Defines the renderer-agnostic vocabulary that lets enclosing containers
// communicate context (embedded chrome, elevation surface, inherited control
// size, semantic accent) to composed children without invading private DOM
// structure via CSS descendant selectors.

export const COMPOSITION_CHROMES = ["default", "bare"] as const;
export type CompositionChrome = (typeof COMPOSITION_CHROMES)[number];

export const COMPOSITION_SURFACES = ["base", "raised", "sunken", "overlay"] as const;
export type CompositionSurface = (typeof COMPOSITION_SURFACES)[number];

/** CSS custom properties that carry inheritable composition context on the Web. */
export const COMPOSITION_CSS_VARS = {
  /** Overrides child outer inset when embedded inside a parent container (e.g. `0px` in `bare` chrome). */
  inset: "--reddb-composition-inset",
  /** Overrides child semantic accent (e.g. a tonal KpiCard painting an embedded Sparkline). */
  accent: "--reddb-composition-accent",
} as const;
