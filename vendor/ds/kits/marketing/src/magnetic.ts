import { REDUCED_MOTION_QUERY } from "@reddb-io/design-system/base";

export const DEFAULT_MAGNETIC_STRENGTH = 0.2;
export const DEFAULT_MAGNETIC_MAX_DISTANCE = 24;

export interface MagneticConfig {
  /** Fraction of the pointer's distance from the element center to follow. */
  strength?: number;
  /** Maximum translation in CSS pixels. */
  maxDistance?: number;
  /** Show the element's attraction boundary while tuning a CTA. */
  debug?: boolean;
}

export type MagneticOptions = number | MagneticConfig;

type NormalizedOptions = Required<MagneticConfig>;

function finite(value: number | undefined, fallback: number): number {
  return value === undefined || !Number.isFinite(value) ? fallback : value;
}

function normalize(options: MagneticOptions | undefined): NormalizedOptions {
  if (typeof options === "number") {
    return {
      strength: finite(options, DEFAULT_MAGNETIC_STRENGTH),
      maxDistance: DEFAULT_MAGNETIC_MAX_DISTANCE,
      debug: false,
    };
  }
  return {
    strength: finite(options?.strength, DEFAULT_MAGNETIC_STRENGTH),
    maxDistance: Math.max(0, finite(options?.maxDistance, DEFAULT_MAGNETIC_MAX_DISTANCE)),
    debug: options?.debug ?? false,
  };
}

/** Attract an element toward its pointer, with reduced motion built in. */
export function magnetic(node: HTMLElement, options?: MagneticOptions) {
  const originalTransform = node.style.transform;
  const originalOutline = node.style.outline;
  const originalOutlineOffset = node.style.outlineOffset;
  const preference =
    typeof globalThis.matchMedia === "function"
      ? globalThis.matchMedia(REDUCED_MOTION_QUERY)
      : undefined;
  let current = normalize(options);
  let listening = false;

  function reset(): void {
    node.style.removeProperty("--reddb-magnetic-x");
    node.style.removeProperty("--reddb-magnetic-y");
    node.style.transform = originalTransform;
  }

  function move(event: PointerEvent): void {
    const bounds = node.getBoundingClientRect();
    let x = (event.clientX - (bounds.left + bounds.width / 2)) * current.strength;
    let y = (event.clientY - (bounds.top + bounds.height / 2)) * current.strength;
    const distance = Math.hypot(x, y);
    if (distance > current.maxDistance && distance > 0) {
      const scale = current.maxDistance / distance;
      x *= scale;
      y *= scale;
    }
    node.style.setProperty("--reddb-magnetic-x", `${x}px`);
    node.style.setProperty("--reddb-magnetic-y", `${y}px`);
    node.style.transform =
      "translate3d(var(--reddb-magnetic-x), var(--reddb-magnetic-y), 0)";
  }

  function stopListening(): void {
    if (!listening) return;
    node.removeEventListener("pointermove", move);
    node.removeEventListener("pointerleave", reset);
    listening = false;
  }

  function sync(): void {
    node.toggleAttribute("data-magnetic", true);
    node.toggleAttribute("data-magnetic-debug", current.debug);
    node.dataset.magneticStrength = String(current.strength);
    node.style.outline = current.debug ? "1px dashed currentColor" : originalOutline;
    node.style.outlineOffset = current.debug ? "4px" : originalOutlineOffset;

    if (preference?.matches) {
      stopListening();
      reset();
      node.toggleAttribute("data-magnetic-disabled", true);
      return;
    }

    node.removeAttribute("data-magnetic-disabled");
    if (!listening) {
      node.addEventListener("pointermove", move);
      node.addEventListener("pointerleave", reset);
      listening = true;
    }
  }

  const preferenceChanged = () => sync();
  if (typeof preference?.addEventListener === "function") {
    preference.addEventListener("change", preferenceChanged);
  } else {
    preference?.addListener(preferenceChanged);
  }
  sync();

  return {
    update(next: MagneticOptions | undefined) {
      current = normalize(next);
      reset();
      sync();
    },
    destroy() {
      stopListening();
      if (typeof preference?.removeEventListener === "function") {
        preference.removeEventListener("change", preferenceChanged);
      } else {
        preference?.removeListener(preferenceChanged);
      }
      reset();
      node.style.outline = originalOutline;
      node.style.outlineOffset = originalOutlineOffset;
      node.removeAttribute("data-magnetic");
      node.removeAttribute("data-magnetic-debug");
      node.removeAttribute("data-magnetic-disabled");
      node.removeAttribute("data-magnetic-strength");
    },
  };
}
