import { REDUCED_MOTION_QUERY } from "@reddb-io/design-system/base";

export const DEFAULT_PARALLAX_SPEED = 0.5;

export interface ParallaxConfig {
  /** Signed depth multiplier: 0 is fixed, 1 follows normal scroll, negatives counter-scroll. */
  speed?: number;
  /** Expose the layer bounds while tuning a scene. */
  debug?: boolean;
}

export type ParallaxOptions = number | ParallaxConfig;

type NormalizedOptions = Required<ParallaxConfig>;

interface Layer {
  node: HTMLElement;
  options: NormalizedOptions;
  animation?: Animation;
}

interface SceneManager {
  register(node: HTMLElement, options: ParallaxOptions | undefined): {
    update(options: ParallaxOptions | undefined): void;
    destroy(): void;
  };
}

type ScrollSource = Window | HTMLElement;

const managers = new WeakMap<HTMLElement, SceneManager>();

function normalize(options: ParallaxOptions | undefined): NormalizedOptions {
  if (typeof options === "number") return { speed: options, debug: false };
  return {
    speed: options?.speed ?? DEFAULT_PARALLAX_SPEED,
    debug: options?.debug ?? false,
  };
}

function finite(value: number, fallback: number): number {
  return Number.isFinite(value) ? value : fallback;
}

/** The shared depth formula used by native keyframes and the JS fallback. */
export function parallaxOffset(speed: number, scrolled: number, sceneBound: number): number {
  const bound = Math.max(0, finite(sceneBound, 0));
  const boundedScroll = Math.min(Math.max(finite(scrolled, 0), 0), bound);
  const depth = (1 - finite(speed, DEFAULT_PARALLAX_SPEED)) * boundedScroll;
  const offset = Math.min(Math.max(depth, -bound), bound);
  return Object.is(offset, -0) ? 0 : offset;
}

function transform(offset: number): string {
  return `translate3d(0, ${offset}px, 0)`;
}

function sceneFor(node: HTMLElement): HTMLElement {
  return node.closest<HTMLElement>("[data-parallax-scene]") ?? node.parentElement ?? node;
}

function sceneBound(scene: HTMLElement): number {
  return Math.max(scene.scrollHeight, scene.getBoundingClientRect().height, 0);
}

function scrollSource(scene: HTMLElement): ScrollSource {
  for (let parent = scene.parentElement; parent; parent = parent.parentElement) {
    const { overflowY } = getComputedStyle(parent);
    if (
      (overflowY === "auto" || overflowY === "scroll") &&
      parent.scrollHeight > parent.clientHeight
    ) {
      return parent;
    }
  }
  return window;
}

function nativeTimelineCanFollow(scene: HTMLElement, source: ScrollSource): boolean {
  for (let parent = scene.parentElement; parent; parent = parent.parentElement) {
    if (source instanceof HTMLElement && parent === source) return true;
    if (parent === document.body || parent === document.documentElement) break;
    const { overflowY } = getComputedStyle(parent);
    if (overflowY === "auto" || overflowY === "hidden" || overflowY === "scroll") {
      return false;
    }
  }
  return source === window;
}

function supportsNativePath(node: HTMLElement, scene: HTMLElement, source: ScrollSource): boolean {
  const timeline = (globalThis as typeof globalThis & { ViewTimeline?: unknown }).ViewTimeline;
  return (
    nativeTimelineCanFollow(scene, source) &&
    typeof globalThis.CSS?.supports === "function" &&
    globalThis.CSS.supports("animation-timeline: view()") &&
    typeof timeline === "function" &&
    typeof node.animate === "function"
  );
}

function createManager(scene: HTMLElement, release: () => void): SceneManager {
  const layers = new Map<HTMLElement, Layer>();
  const source = scrollSource(scene);
  const preference =
    typeof globalThis.matchMedia === "function"
      ? globalThis.matchMedia(REDUCED_MOTION_QUERY)
      : undefined;
  let listening = false;

  function stopListening(): void {
    if (listening) {
      source.removeEventListener("scroll", updateFallback);
      listening = false;
    }
  }

  function stopAnimations(): void {
    for (const layer of layers.values()) {
      layer.animation?.cancel();
      layer.animation = undefined;
    }
  }

  function mark(layer: Layer, path: "css" | "js"): void {
    layer.node.dataset.parallaxPath = path;
    layer.node.dataset.parallaxSpeed = String(layer.options.speed);
    layer.node.toggleAttribute("data-parallax-debug", layer.options.debug);
  }

  function disable(path: "css" | "js"): void {
    stopListening();
    stopAnimations();
    for (const layer of layers.values()) {
      mark(layer, path);
      layer.node.toggleAttribute("data-parallax-disabled", true);
      layer.node.style.transform = "none";
    }
  }

  function updateFallback(): void {
    const bounds = scene.getBoundingClientRect();
    const bound = sceneBound(scene);
    const scrollportTop = source instanceof HTMLElement
      ? source.getBoundingClientRect().top
      : 0;
    const scrolled = Math.min(Math.max(scrollportTop - bounds.top, 0), bound);
    for (const layer of layers.values()) {
      mark(layer, "js");
      layer.node.style.transform = transform(
        parallaxOffset(layer.options.speed, scrolled, bound),
      );
    }
  }

  function startNative(): void {
    const bound = sceneBound(scene);
    const ViewTimeline = (
      globalThis as typeof globalThis & {
        ViewTimeline: new (options: { subject: Element; axis: "block" }) => AnimationTimeline;
      }
    ).ViewTimeline;

    for (const layer of layers.values()) {
      mark(layer, "css");
      layer.node.style.transform = "";
      layer.animation = layer.node.animate(
        [
          { transform: transform(parallaxOffset(layer.options.speed, 0, bound)) },
          { transform: transform(parallaxOffset(layer.options.speed, bound, bound)) },
        ],
        {
          fill: "both",
          timeline: new ViewTimeline({ subject: scene, axis: "block" }),
          rangeStart: "entry 100%",
          rangeEnd: "exit 0%",
        } as KeyframeAnimationOptions,
      );
    }
  }

  function sync(): void {
    const native = [...layers.values()].every(({ node }) =>
      supportsNativePath(node, scene, source),
    );
    if (preference?.matches) {
      disable(native ? "css" : "js");
      return;
    }
    for (const layer of layers.values()) {
      layer.node.removeAttribute("data-parallax-disabled");
    }
    if (native) {
      stopListening();
      stopAnimations();
      startNative();
      return;
    }
    stopAnimations();
    if (!listening) {
      source.addEventListener("scroll", updateFallback, { passive: true });
      listening = true;
    }
    updateFallback();
  }

  const preferenceChanged = () => sync();
  if (typeof preference?.addEventListener === "function") {
    preference.addEventListener("change", preferenceChanged);
  } else {
    preference?.addListener(preferenceChanged);
  }

  function stopPreference(): void {
    if (typeof preference?.removeEventListener === "function") {
      preference.removeEventListener("change", preferenceChanged);
    } else {
      preference?.removeListener(preferenceChanged);
    }
  }

  return {
    register(node, options) {
      const layer: Layer = { node, options: normalize(options) };
      layers.set(node, layer);
      sync();
      return {
        update(next) {
          layer.options = normalize(next);
          sync();
        },
        destroy() {
          layer.animation?.cancel();
          layer.node.style.transform = "";
          layer.node.removeAttribute("data-parallax-path");
          layer.node.removeAttribute("data-parallax-speed");
          layer.node.removeAttribute("data-parallax-debug");
          layer.node.removeAttribute("data-parallax-disabled");
          layers.delete(node);
          if (layers.size === 0) {
            stopListening();
            stopAnimations();
            stopPreference();
            release();
          } else {
            sync();
          }
        },
      };
    },
  };
}

/**
 * Give an element parallax depth. Layers in the nearest ParallaxScene share one
 * passive fallback listener; a plain parent element is the implicit scene.
 */
export function parallax(node: HTMLElement, options?: ParallaxOptions) {
  const scene = sceneFor(node);
  let manager = managers.get(scene);
  if (!manager) {
    manager = createManager(scene, () => managers.delete(scene));
    managers.set(scene, manager);
  }
  return manager.register(node, options);
}
