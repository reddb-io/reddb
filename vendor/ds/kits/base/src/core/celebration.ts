// Renderer-agnostic positive-feedback & radial spark engine.
//
// Computes deterministic, golden-angle spark trajectories bound strictly to
// semantic theme color roles (never raw hex). Respects both `MotionLevel` and
// `prefers-reduced-motion` so `calm` / reduced-motion contexts never emit
// spatial particles while retaining an optional subtle confirmation pulse.

export const MOTION_LEVELS = ["calm", "tactile", "expressive", "playful"] as const;
export type MotionLevel = (typeof MOTION_LEVELS)[number];

export const CELEBRATION_INTENSITIES = ["subtle", "spark", "celebrate"] as const;
export type CelebrationIntensity = (typeof CELEBRATION_INTENSITIES)[number];

export const SPARK_COLOR_SLOTS = ["primary", "success", "info", "warning"] as const;
export type SparkColorSlot = (typeof SPARK_COLOR_SLOTS)[number];

export interface SparkParticle {
  id: number;
  /** Horizontal travel in px from origin. */
  dx: number;
  /** Vertical travel in px from origin. */
  dy: number;
  /** Particle diameter in px (tokenized to 4..7px range). */
  size: number;
  /** Stagger delay in ms. */
  delayMs: number;
  /** Flight duration in ms. */
  durationMs: number;
  /** Theme semantic slot used to paint this particle. */
  color: SparkColorSlot;
}

export interface CelebrationOptions {
  intensity?: CelebrationIntensity;
  motion?: MotionLevel;
  reducedMotion?: boolean;
  seed?: number;
  /**
   * The level's spark budget, `--reddb-motion-celebration-particles` where the
   * burst fires; the level's own `CELEBRATION_BUDGET` when absent.
   */
  budget?: number;
}

/**
 * Each level's spark budget, the tokens' `celebration_particles`: the most
 * sparks one burst may draw. A few at tactile, a burst at expressive, a shower
 * at playful; calm emits none.
 */
export const CELEBRATION_BUDGET: Readonly<Record<MotionLevel, number>> = {
  calm: 0,
  tactile: 14,
  expressive: 36,
  playful: 90,
};

/** The share of the budget each intensity spends: a milestone spends it all. */
const INTENSITY_SHARE: Record<CelebrationIntensity, number> = {
  subtle: 0,
  spark: 0.4,
  celebrate: 1,
};

/** How many sparks a burst of `intensity` draws from `budget`: GPUI's `compute_sparks_with_budget` count. */
export function sparkCount(intensity: CelebrationIntensity, budget: number): number {
  return Math.max(0, Math.round(budget * INTENSITY_SHARE[intensity]));
}

const GOLDEN_ANGLE = Math.PI * (3 - Math.sqrt(5));

/** The platform preference takes precedence over component and inherited motion. */
export function celebrationMotion(requested: MotionLevel | undefined, reduced: boolean): MotionLevel {
  return reduced ? "calm" : requested ?? "tactile";
}

/** Compute deterministic radial spark particles for a positive-feedback moment. */
export function computeSparks(options: CelebrationOptions = {}): SparkParticle[] {
  const intensity = options.intensity ?? "spark";
  const motion = celebrationMotion(options.motion, options.reducedMotion ?? false);
  if (motion === "calm" || intensity === "subtle") {
    return [];
  }

  const count = sparkCount(intensity, options.budget ?? CELEBRATION_BUDGET[motion]);
  const radiusBase = intensity === "celebrate" ? 76 : 46;
  const durationBase = intensity === "celebrate" ? 680 : 500;
  const seed = options.seed ?? 1;

  const particles: SparkParticle[] = [];
  for (let i = 0; i < count; i++) {
    const angle = i * GOLDEN_ANGLE + (seed % 7) * 0.45;
    const radialFactor = 0.65 + (((i * 37 + seed * 13) % 100) / 100) * 0.55;
    const radius = radiusBase * radialFactor;
    const dx = Math.round(Math.cos(angle) * radius * 10) / 10;
    const dy = Math.round((Math.sin(angle) * radius - (intensity === "celebrate" ? 12 : 6)) * 10) / 10;
    const size = 5 + ((i + seed) % 4);
    const delayMs = (i % 5) * 22;
    const durationMs = durationBase + ((i * 29) % 150);
    const color = SPARK_COLOR_SLOTS[(i + seed) % SPARK_COLOR_SLOTS.length]!;
    particles.push({ id: i, dx, dy, size, delayMs, durationMs, color });
  }
  return particles;
}
