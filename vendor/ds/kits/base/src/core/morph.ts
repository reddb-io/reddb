/**
 * A shared-element morph ("magic move"): a surface that opens is drawn growing
 * out of the element it came from — a table row into the inspector drawer, a
 * chart tile into its expanded dialog. GPUI's `Dialog::morph_from` draws the
 * same frames.
 *
 * The destination itself moves: no clone, nothing scaled, so its text stays
 * crisp and its semantics and focus are the destination's own from the first
 * frame. It is translated so its top-left starts on the source's, and clipped
 * to the source's size (as much of it as the destination has). On the motion
 * level's settle spring × the Density's tempo, the translate runs to zero and
 * the clip opens to the whole surface plus `MORPH_REACH` on every side, so its
 * shadow is never cut when the run ends. It fades in over the first
 * `MORPH_FADE` of the travel, as the source's place gives way to it.
 *
 * While it runs, the destination carries `data-morph` and its own CSS entrance
 * (a dialog's rise, a drawer's slide) is cancelled. Calm and reduced motion
 * have no settle spring: nothing morphs and that entrance runs as it is.
 */
import { calmScope, REDUCED_MOTION_QUERY } from "./motion-preference";
import { settleSpring, springRun } from "./spring-retarget";

/** How far past the destination's edges the clip opens by the end, in pixels: its shadow's reach. */
export const MORPH_REACH = 64;

/** The share of the travel over which the destination fades in. */
export const MORPH_FADE = 0.25;

/** A box in viewport pixels. */
export interface MorphBox {
  left: number;
  top: number;
  width: number;
  height: number;
}

/** One frame of a morph, at spring position `p` (it may pass 1 while the spring overshoots). */
export interface MorphFrame {
  /** Where the destination is drawn from its own place. */
  x: number;
  y: number;
  /** The clip, inward from each of the destination's edges (negative reaches past it). */
  top: number;
  right: number;
  bottom: number;
  left: number;
  opacity: number;
}

/**
 * The frame at spring position `p` of a morph from the box `from` to the box
 * `to`. What is visible runs from `from`'s top-left at as much of its size as
 * `to` has, to `to` widened by `MORPH_REACH`; both the move and the clip are
 * straight lines in `p`, so a frame can be keyed at any `p` and the rest
 * interpolate exactly.
 */
export function morphFrame(from: MorphBox, to: MorphBox, p: number): MorphFrame {
  const width = Math.min(from.width, to.width);
  const height = Math.min(from.height, to.height);
  const lerp = (a: number, b: number) => a + (b - a) * p;
  const x = (from.left - to.left) * (1 - p);
  const y = (from.top - to.top) * (1 - p);
  // The visible box, in page pixels, and the clip it makes on the moved destination.
  const left = lerp(from.left, to.left - MORPH_REACH);
  const top = lerp(from.top, to.top - MORPH_REACH);
  const right = lerp(from.left + width, to.left + to.width + MORPH_REACH);
  const bottom = lerp(from.top + height, to.top + to.height + MORPH_REACH);
  const round = (value: number) => Math.round(value * 100) / 100 || 0;
  return {
    x: round(x),
    y: round(y),
    top: round(top - (to.top + y)),
    left: round(left - (to.left + x)),
    right: round(to.left + x + to.width - right),
    bottom: round(to.top + y + to.height - bottom),
    opacity: Math.min(1, Math.max(0, p / MORPH_FADE)),
  };
}

function keyframe(frame: MorphFrame, offset: number): Keyframe {
  return {
    offset,
    transform: `translate(${frame.x}px, ${frame.y}px)`,
    clipPath: `inset(${frame.top}px ${frame.right}px ${frame.bottom}px ${frame.left}px)`,
    opacity: frame.opacity,
  };
}

function visible(box: DOMRect, win: Window) {
  return box.width > 0 && box.height > 0 && box.bottom >= 0 && box.right >= 0 && box.top <= win.innerHeight && box.left <= win.innerWidth;
}

/**
 * Morphs `to` out of `from` (an element or its ID) on the settle spring, and
 * returns what stops it. `fallbackMs` runs the move on the standard ease when
 * the theme ships no spring physics; without it nothing morphs there.
 * Nothing morphs when either is missing or unseen, when the document is
 * hidden, or at calm or under reduced motion: `to` enters as it would anyway.
 */
export function morphPresentation(to: HTMLElement, from: HTMLElement | string, fallbackMs?: number): () => void {
  const doc = to.ownerDocument;
  const win = doc.defaultView;
  const source = typeof from === "string" ? doc.getElementById(from) : from;
  if (
    !win ||
    !source ||
    source === to ||
    to.contains(source) ||
    doc.hidden ||
    calmScope(to) ||
    calmScope(source) ||
    win.matchMedia?.(REDUCED_MOTION_QUERY).matches
  )
    return () => {};
  const spring = settleSpring(to);
  const curve = spring && springRun(spring);
  const run = spring && curve
    ? { easing: curve.easing, seconds: curve.seconds * spring.tempo }
    : fallbackMs !== undefined && Number.isFinite(fallbackMs) && fallbackMs > 0
      ? { easing: "cubic-bezier(.16,1,.3,1)", seconds: Math.min(1500, fallbackMs) / 1000 }
      : undefined;
  const a = source.getBoundingClientRect();
  if (!run || !visible(a, win) || typeof to.animate !== "function") return () => {};
  // The destination's own entrance (a dialog's rise, a drawer's slide from its
  // starting style) gives way to the morph, before its place is measured; a
  // backdrop keeps its fade.
  const entrances = (to.getAnimations?.() ?? []).filter(
    (animation) =>
      (typeof CSSAnimation === "function" && animation instanceof CSSAnimation) ||
      (typeof CSSTransition === "function" && animation instanceof CSSTransition),
  );
  for (const animation of entrances) animation.cancel();
  const b = to.getBoundingClientRect();
  if (!visible(b, win)) return () => {};
  to.setAttribute("data-morph", "");
  const animation = to.animate(
    [keyframe(morphFrame(a, b, 0), 0), keyframe(morphFrame(a, b, MORPH_FADE), MORPH_FADE), keyframe(morphFrame(a, b, 1), 1)],
    { duration: run.seconds * 1000, easing: run.easing },
  );
  let done = false;
  const stop = () => {
    if (done) return;
    done = true;
    animation.cancel();
    to.removeAttribute("data-morph");
  };
  animation.finished.then(stop, stop);
  return stop;
}
