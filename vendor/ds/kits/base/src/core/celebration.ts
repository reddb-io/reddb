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
}

const INTENSITY_BASE_COUNT: Record<CelebrationIntensity, number> = {
  subtle: 0,
  spark: 10,
  celebrate: 24,
};

// The budget grows at each level: a few sparks at tactile, a burst at expressive,
// a shower at playful. Calm emits none.
const MOTION_SCALE: Record<MotionLevel, number> = {
  calm: 0,
  tactile: 0.5,
  expressive: 1,
  playful: 1.45,
};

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

  const baseCount = INTENSITY_BASE_COUNT[intensity];
  const count = Math.max(0, Math.round(baseCount * MOTION_SCALE[motion]));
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
