/**
 * Retargeting a moving spring with the speed it had. When a movement on the
 * motion level's settle spring is interrupted (a tab chosen while the edge is
 * still travelling), the next run starts from where it is drawn and keeps its
 * velocity, so quick changes read as one continuous motion instead of a stop
 * and a fresh start.
 *
 * The closed form is the Tokens Layer's `springState`, which GPUI shares; a
 * test holds this copy to the shipped physics. The physics come from the
 * level's `--reddb-motion-settle-stiffness` and `-damping`, so calm and reduced
 * motion (no settle spring) never retarget: they land at once.
 */

/** The share of the distance a spring may still be away from its target when it counts as settled. */
export const SPRING_REST = 0.005;

/** A spring's physics, at mass 1. */
export interface SpringPhysics {
  stiffness: number;
  damping: number;
}

/** The settle spring of the motion level in effect, and the Density's tempo on its durations. */
export interface SettleSpring extends SpringPhysics {
  tempo: number;
}

/** A box in viewport pixels, as `getBoundingClientRect` reports it. */
export interface SpringBox {
  left: number;
  top: number;
  width: number;
  height: number;
}

/**
 * Position and velocity of a unit spring released from 0 toward 1 with
 * `velocity` (in whole distances per second), `seconds` after release.
 */
export function springState(spec: SpringPhysics, seconds: number, velocity = 0): { position: number; velocity: number } {
  const w0 = Math.sqrt(spec.stiffness);
  const zeta = spec.damping / (2 * w0);
  if (zeta < 1) {
    const a = zeta * w0;
    const wd = w0 * Math.sqrt(1 - zeta * zeta);
    const b = (a - velocity) / wd;
    const envelope = Math.exp(-a * seconds);
    const cos = Math.cos(wd * seconds);
    const sin = Math.sin(wd * seconds);
    return {
      position: 1 - envelope * (cos + b * sin),
      velocity: envelope * ((a - b * wd) * cos + (a * b + wd) * sin),
    };
  }
  const c = w0 - velocity;
  const envelope = Math.exp(-w0 * seconds);
  return { position: 1 - envelope * (1 + c * seconds), velocity: envelope * (w0 - c + w0 * c * seconds) };
}

/** Seconds until the spring stays within `SPRING_REST` of its target, rounded up to 10ms, as the tokens derive. */
export function springSettleSeconds(spec: SpringPhysics, velocity = 0): number {
  let last = 0;
  for (let ms = 0; ms <= 5000; ms++) {
    if (Math.abs(1 - springState(spec, ms / 1000, velocity).position) > SPRING_REST) last = ms + 1;
  }
  return Math.ceil(last / 10) / 100;
}

/** A run of the spring from `velocity`: a CSS `linear()` easing sampled every 10ms, to 4 decimals, and its length in seconds. */
export function springRun(spec: SpringPhysics, velocity = 0): { easing: string; seconds: number } {
  const seconds = springSettleSeconds(spec, velocity);
  const points = Math.max(2, Math.round(seconds * 100) + 1);
  const stops = Array.from({ length: points }, (_, i) => {
    if (i === points - 1) return "1";
    return String(Number(springState(spec, (seconds * i) / (points - 1), velocity).position.toFixed(4)));
  });
  return { easing: `linear(${stops.join(", ")})`, seconds };
}

/** The settle spring `element` moves on, or `undefined` at calm, under reduced motion or with no physics shipped. */
export function settleSpring(element: Element): SettleSpring | undefined {
  const style = getComputedStyle(element);
  const stiffness = Number.parseFloat(style.getPropertyValue("--reddb-motion-settle-stiffness"));
  const damping = Number.parseFloat(style.getPropertyValue("--reddb-motion-settle-damping"));
  if (!(stiffness > 0) || !(damping > 0)) return undefined;
  return { stiffness, damping, tempo: Number.parseFloat(style.getPropertyValue("--reddb-motion-tempo")) || 1 };
}

/** The greatest speed a retarget carries, in whole distances per second: a near-zero distance never flings. */
const MAX_VELOCITY = 40;

/**
 * The velocity, in whole distances of the new move per second, that a new run
 * from `start` to `end` keeps from a run carrying a box from `from` to `to`
 * that began `elapsedMs` ago with `velocity`. It follows the new move's longer
 * axis; a move shorter than a pixel starts at rest.
 */
export function carriedVelocity(
  spring: SettleSpring,
  run: { from: SpringBox; to: SpringBox; velocity: number },
  elapsedMs: number,
  start: SpringBox,
  end: SpringBox,
): number {
  const { velocity } = springState(spring, elapsedMs / 1000 / spring.tempo, run.velocity);
  const dx = end.left - start.left;
  const dy = end.top - start.top;
  const [travel, along] = Math.abs(dx) >= Math.abs(dy) ? [dx, run.to.left - run.from.left] : [dy, run.to.top - run.from.top];
  if (Math.abs(travel) < 1) return 0;
  // Spring-time speed in pixels, over the new distance: the tempo cancels.
  const carried = (along * velocity) / travel;
  return Math.max(-MAX_VELOCITY, Math.min(MAX_VELOCITY, carried));
}
