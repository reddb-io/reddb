import type { VisualAuraGlow } from "../../composites/decorative-motion.variants";
/** Portable VisualAura properties shared by native adapters. */
export interface VisualAuraContract {
    /** Theme-owned colour role that paints the glow: the accent, the quiet surface, or ink. */
    glow?: VisualAuraGlow;
}
