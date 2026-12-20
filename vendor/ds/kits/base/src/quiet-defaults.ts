import { getContext, setContext } from "svelte";
import {
  QUIET_DEFAULTS_CONTEXT,
  quietDefaultsFor,
  type QuietDefaults,
  type RegionDensity,
  type RegionTheme,
} from "./core/quiet-defaults";

type RegionAxes = { theme?: RegionTheme; density?: RegionDensity };

/**
 * Provide a region's Theme and Density to the components inside it, so they
 * resolve an unset emphasis to its quiet form at Tiny in the Application
 * Theme. `AppearanceRegion` calls this; a product that writes `data-theme` and
 * `data-density` itself calls it beside them to opt in. Pass a function to
 * follow axes that change. Unset axes inherit the parent region's.
 */
export function setQuietDefaults(axes: RegionAxes | (() => RegionAxes)): QuietDefaults {
  const parent = getQuietDefaults();
  const read = typeof axes === "function" ? axes : () => axes;
  const region: QuietDefaults = {
    get theme() {
      return quietDefaultsFor(read(), parent).theme;
    },
    get density() {
      return quietDefaultsFor(read(), parent).density;
    },
    get quiet() {
      return quietDefaultsFor(read(), parent).quiet;
    },
  };
  setContext(QUIET_DEFAULTS_CONTEXT, region);
  return region;
}

/** The nearest region's axes, or `undefined` outside any provider (today's loud defaults). */
export function getQuietDefaults(): QuietDefaults | undefined {
  return getContext<QuietDefaults | undefined>(QUIET_DEFAULTS_CONTEXT);
}
