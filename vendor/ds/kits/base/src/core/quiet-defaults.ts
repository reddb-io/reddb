// Quiet by default in a dense Application tool (issue 1027).
//
// At the Tiny Density stop in the Application Theme, a control the caller did
// not give an emphasis draws its quiet form: a dense workspace is mostly
// chrome, and the loud forms read as noise there. An explicit prop always
// wins, and every other Theme × Density cell keeps today's defaults.
//
// Theme and Density are attributes on the DOM, which components cannot read
// while rendering on the server, and no class may select an appearance axis.
// So the region that sets them — `AppearanceRegion`, or a product that sets
// the attributes itself and opts in — also provides them here, and each
// component resolves its unset emphasis from that.

/** The `data-theme` values a region can set. */
export const REGION_THEMES = ["application", "marketing", "article"] as const;
export type RegionTheme = (typeof REGION_THEMES)[number];

/** The `data-density` values a region can set. */
export const REGION_DENSITIES = ["tiny", "compact", "comfortable", "spacious"] as const;
export type RegionDensity = (typeof REGION_DENSITIES)[number];

/** The context key both adapters use to provide a region's axes. */
export const QUIET_DEFAULTS_CONTEXT = Symbol.for("reddb.quiet-defaults");

/** A region's Theme and Density as the nearest provider set them, and whether its defaults are quiet. */
export interface QuietDefaults {
  readonly theme?: RegionTheme;
  readonly density?: RegionDensity;
  readonly quiet: boolean;
}

/**
 * A region's axes: its own, else its parent region's. A nested region resets
 * the defaults by recomputing them, so a Compact or Marketing island inside a
 * Tiny Application workspace is loud again.
 */
export function quietDefaultsFor(
  own: { theme?: RegionTheme; density?: RegionDensity },
  parent?: QuietDefaults,
): QuietDefaults {
  const theme = own.theme ?? parent?.theme;
  const density = own.density ?? parent?.density;
  return { theme, density, quiet: theme === "application" && density === "tiny" };
}

/** Whether a component inside `region` draws its quiet emphasis when none is set. */
export function isQuiet(region?: QuietDefaults): boolean {
  return region?.quiet ?? false;
}

/** Tabs: the active label takes the red copy role only on the quiet `text` strip in a quiet region. */
export function tabsAccent(quiet: boolean, variant: "underline" | "text"): boolean {
  return quiet && variant === "text";
}

/** Tabs: the quiet `text` tabs, else `underline`. */
export function tabsDefaultVariant(quiet: boolean): "underline" | "text" {
  return quiet ? "text" : "underline";
}

/** ToggleGroup: the quiet `filled` group, else `outline`. */
export function toggleGroupDefaultVariant(quiet: boolean): "outline" | "filled" {
  return quiet ? "filled" : "outline";
}

/** Input: the quiet `filled` field, else `outline`. */
export function inputDefaultVariant(quiet: boolean): "outline" | "filled" {
  return quiet ? "filled" : "outline";
}

/** Disclosure: the quiet `flush` section, else `framed`. */
export function disclosureDefaultVariant(quiet: boolean): "framed" | "flush" {
  return quiet ? "flush" : "framed";
}

/**
 * Badge: a toned Badge keeps its ink on the shared muted fill (`neutral`), and
 * a neutral Badge is its ink alone (`text`); else `tinted`.
 */
export function badgeDefaultVariant(quiet: boolean, tone: string, series?: string): "tinted" | "neutral" | "text" {
  if (!quiet) return "tinted";
  // A series Badge names a kind (an HTTP method): its colour sits in the shared
  // neutral pill, so the hue is not the only thing carrying it.
  return tone === "neutral" && series === undefined ? "text" : "neutral";
}

/** Sizes at which a `mono` Badge is a tag: a method or a counter beside a row's title. */
const TAG_SIZES = new Set(["3xs", "2xs", "xs"]);

/**
 * Badge: inside a quiet region a small `mono` Badge is a tag: a pill set under
 * the caption role, so a method tag reads as a quiet token rather than as loud as
 * the title beside it. Elsewhere it keeps the caption role and its size's radius.
 */
export function badgeIsTag(quiet: boolean, mono: boolean, size: string): boolean {
  return quiet && mono && TAG_SIZES.has(size);
}

/**
 * Button: at `xs` and below a Button with no emphasis is a `soft` command, a
 * quiet body with the subtle edge (a compact "+ Collection" or "Copy"); else
 * `secondary`. A bare label stays available as an explicit `text`, an explicit
 * `ghost` stays ghost, and IconButton keeps its ghost: its hover fill is the
 * only affordance an icon-only button has.
 */
export function buttonDefaultVariant(quiet: boolean, size: string): "secondary" | "soft" {
  return quiet && (size === "xs" || size === "2xs" || size === "3xs") ? "soft" : "secondary";
}
