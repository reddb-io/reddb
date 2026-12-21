/**
 * Rubber-band bounds. A drag that runs past a limit (a split divider at its
 * min or max) keeps following the pointer with growing resistance, never more
 * than the Density's reach past the limit, and springs back to the limit on
 * `snappy` when released. The value the drag commits stays inside its bounds:
 * the stretch is drawn as a `translate`, never laid out.
 *
 * - Tiny halves the reach, as every stretch and overshoot at Tiny.
 * - Calm and reduced motion (no settle spring) stop hard at the limit.
 *
 * GPUI mirrors this in `base::motion` (`rubber_band`, `RUBBER_BAND_REACH`).
 */

import { settleSpring } from "./spring-retarget";

/** How far past its limit a drag may be drawn, in px, by Density: half at Tiny. */
export const RUBBER_BAND_REACH = { tiny: 16, compact: 32, comfortable: 32, spacious: 32 } as const;

/** How much of the pointer's first pixels past the limit the drawn stretch follows. */
export const RUBBER_BAND_GIVE = 0.55;

/**
 * The stretch drawn for a drag `over` px past its limit (signed): it follows at
 * `RUBBER_BAND_GIVE` at first, then gives less and less, approaching `reach`.
 */
export function rubberBand(over: number, reach: number): number {
  if (!(reach > 0) || !Number.isFinite(over) || over === 0) return 0;
  const stretch = reach * (1 - 1 / ((RUBBER_BAND_GIVE * Math.abs(over)) / reach + 1));
  return Math.sign(over) * stretch;
}

/**
 * The reach `element` stretches by, from the nearest Density region; `0` at
 * calm and under reduced motion, where a drag stops hard at its limit.
 */
export function rubberBandReach(element: Element): number {
  if (!settleSpring(element)) return 0;
  const density = element.closest("[data-density]")?.getAttribute("data-density");
  return density && density in RUBBER_BAND_REACH ? RUBBER_BAND_REACH[density as keyof typeof RUBBER_BAND_REACH] : RUBBER_BAND_REACH.comfortable;
}

/**
 * Springs `element` back from a drawn stretch of `from` px along `axis` to its
 * place, on `snappy` × the Density tempo. Returns the animation, to cancel
 * when a new drag begins; nothing at calm or under reduced motion.
 */
export function snapBack(element: HTMLElement, axis: "x" | "y", from: number): Animation | undefined {
  if (from === 0 || typeof element.animate !== "function" || !settleSpring(element)) return undefined;
  const style = getComputedStyle(element);
  const easing = style.getPropertyValue("--reddb-spring-snappy").trim() || "ease-out";
  const duration = Number.parseFloat(style.getPropertyValue("--reddb-spring-snappy-duration")) || 320;
  const tempo = Number.parseFloat(style.getPropertyValue("--reddb-motion-tempo")) || 1;
  const translate = (px: number) => (axis === "x" ? `${px}px 0px` : `0px ${px}px`);
  return element.animate([{ translate: translate(from) }, { translate: translate(0) }], { duration: duration * tempo, easing });
}
