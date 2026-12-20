import { observeActivity } from "./operational-motion";

/**
 * A number that counts toward its target, after franciscop/ola: when the
 * target moves mid-flight, the count keeps its current speed and curves
 * smoothly toward the new one instead of restarting from rest.
 *
 * The offset from the target follows a cubic Hermite with x(0) = x0,
 * x'(0) = v0 and x(T) = x'(T) = 0.
 */
export interface TickerState {
  /** The target the count is heading for. */
  target: number;
  /** Offset from the target when the current leg started. */
  x0: number;
  /** Velocity (units per ms) when the current leg started. */
  v0: number;
  /** When the current leg started, in ms. */
  start: number;
  /** How long a leg runs, in ms. */
  duration: number;
}

/** Position and velocity of a leg at `now`. Settled legs return the target and 0. */
export function tickerSample(state: TickerState, now: number): { value: number; velocity: number; done: boolean } {
  const T = state.duration;
  const t = Math.min(Math.max(now - state.start, 0), T);
  if (T <= 0 || t >= T) return { value: state.target, velocity: 0, done: true };
  const { x0, v0 } = state;
  const a = -(3 * x0 + 2 * v0 * T) / (T * T);
  const b = (2 * x0 + v0 * T) / (T * T * T);
  return {
    value: state.target + x0 + v0 * t + a * t * t + b * t * t * t,
    velocity: v0 + 2 * a * t + 3 * b * t * t,
    done: false,
  };
}

/** Start a new leg toward `target` from wherever the count is now, keeping its velocity. */
export function tickerRetarget(state: TickerState, target: number, now: number, duration: number): TickerState {
  const { value, velocity } = tickerSample(state, now);
  return { target, x0: value - target, v0: velocity, start: now, duration };
}

/** Decimals the target shows, so a count toward 12 reads 7, 8, 9… and toward 1.25 reads 1.03… */
export function tickerDecimals(target: number): number {
  if (!Number.isFinite(target) || Number.isInteger(target)) return 0;
  return Math.min(4, (String(target).split(".")[1] ?? "").length);
}

function ms(raw: string): number {
  const value = parseFloat(raw);
  if (!Number.isFinite(value)) return 0;
  return raw.trim().endsWith("ms") ? value : value * 1000;
}

/**
 * Paint-only counting for an element: `update` hands it each new value and
 * `paint` receives every frame's reading. A leg runs twice the level's settle
 * time, scaled by the Density tempo; calm, reduced motion, a hidden tab or an
 * off-screen element paint the target at once.
 */
export function valueTicker(element: Element, paint: (value: number) => void) {
  const win = element.ownerDocument.defaultView;
  let state: TickerState | undefined,
    frame = 0,
    allowed = false;
  const now = () => win?.performance?.now() ?? Date.now();
  const stopFrame = () => {
    if (frame) win?.cancelAnimationFrame?.(frame);
    frame = 0;
  };
  const tick = () => {
    frame = 0;
    if (!state) return;
    const sample = tickerSample(state, now());
    paint(sample.value);
    if (!sample.done) frame = win?.requestAnimationFrame?.(tick) ?? 0;
  };
  const settle = () => {
    stopFrame();
    if (state) {
      state = { ...state, x0: 0, v0: 0, duration: 0 };
      paint(state.target);
    }
  };
  const stop = observeActivity(element, (next) => {
    allowed = next;
    if (!next) settle();
  });
  return {
    update(target: number) {
      if (!Number.isFinite(target)) return;
      if (!state || !allowed || !win?.requestAnimationFrame) {
        state = { target, x0: 0, v0: 0, start: now(), duration: 0 };
        paint(target);
        return;
      }
      const style = win.getComputedStyle(element);
      const tempo = parseFloat(style.getPropertyValue("--reddb-motion-tempo")) || 1;
      const duration = ms(style.getPropertyValue("--reddb-motion-settle-duration")) * 2 * tempo;
      state = tickerRetarget(state, target, now(), duration);
      if (duration <= 0) settle();
      else if (!frame) frame = win.requestAnimationFrame(tick);
    },
    destroy() {
      stopFrame();
      stop();
    },
  };
}
