import { REDUCED_MOTION_QUERY, watchMediaPreference } from "./core/motion-preference";
export { REDUCED_MOTION_QUERY };

export interface ReducedMotionPreference {
  readonly current: boolean;
}

/**
 * A component-scoped reactive view of the reader's motion preference.
 *
 * The browser media query remains the source of truth. The rune mirrors it so
 * a mounted component follows preference changes without owning listeners.
 */
export function useReducedMotion(): ReducedMotionPreference {
  let current = $state(false);

  $effect(() => {
    if (typeof globalThis.matchMedia !== "function") return;

    const query = globalThis.matchMedia(REDUCED_MOTION_QUERY);
    const sync = () => {
      current = query.matches;
    };
    sync();

    return watchMediaPreference(query, sync);
  });

  return {
    get current() {
      return current;
    },
  };
}
