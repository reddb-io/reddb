import type { Tone } from "../../tone";
import type { CelebrationIntensity, MotionLevel } from "../celebration";

/** Canonical portable Celebration properties shared by Svelte, React, and GPUI (ADR 0064). */
export interface CelebrationContract {
  /** Semantic positive-feedback intensity: `subtle` (ring), `spark` (burst), `celebrate` (milestone). */
  intensity?: CelebrationIntensity;
  /** Semantic tone coloring the confirmation ring. Defaults to `success`. */
  tone?: Tone;
  /** Whether a celebration burst is currently active. */
  active?: boolean;
  /** Changing this token replays the burst cleanly without unmounting children. */
  triggerKey?: string | number;
  /** Optional local motion intensity override; inherits `data-motion` when omitted. */
  motion?: MotionLevel;
  /** When true, clicking inside the wrapper automatically fires a celebration burst. */
  triggerOnClick?: boolean;
}
