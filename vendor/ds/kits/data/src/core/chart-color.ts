import { tokenColor, type ColorToken, type ChartPalette } from "@reddb-io/design-system/base/recipes";
export type { ColorToken, ChartPalette };
/** Ten categorical positions for up to ten competing entities. Scheme-aware tokens. */
export const CHART_PALETTE_10: readonly ColorToken[] = Object.freeze(Array.from({ length: 10 }, (_, i) => `--reddb-color-chart-${i + 1}` as ColorToken));
/** Forty categorical positions; the first ten match the smaller package. */
export const CHART_PALETTE_40: readonly ColorToken[] = Object.freeze(Array.from({ length: 40 }, (_, i) => `--reddb-color-chart-${i + 1}` as ColorToken));
/** Select by competing identities, never by the number of samples in a series. */
export function chartPaletteFor(count: number): readonly ColorToken[] {
  if (!Number.isInteger(count) || count < 0) throw new Error("Chart palette count must be a nonnegative integer");
  return count <= 10 ? CHART_PALETTE_10 : CHART_PALETTE_40;
}
type ColorItem = { id?: string; color?: ColorToken; series?: number };
/** Collision-free through forty entities. Sorting the same identity set never reassigns a color.
 * Different identity sets may remap: pass a shared palette for cross-chart/live identity persistence.
 * Above forty positions repeat; labels/selection remain necessary.
 */
export function automaticChartPalette(items: readonly { id: string }[]): ChartPalette {
  const compare = new Intl.Collator("en", { numeric: true }).compare;
  const ids = [...new Set(items.map(item => item.id))].sort((a, b) => compare(a, b) || (a < b ? -1 : a > b ? 1 : 0));
  const colors = chartPaletteFor(ids.length);
  return Object.fromEntries(ids.map((id, index) => [id, colors[index % colors.length]!]));
}
/** Explicit token, application palette, explicit legacy role, then automatic token. */
export function chartColorToken(item: ColorItem, palette?: ChartPalette, automatic?: ChartPalette): ColorToken | undefined {
  return item.color ?? (item.id ? palette?.[item.id] : undefined) ?? (item.series !== undefined ? undefined : item.id ? automatic?.[item.id] : undefined);
}
/** Resolve once for plot, legend and readout in both native implementations. */
export function chartColor(item: ColorItem, palette?: ChartPalette, automatic?: ChartPalette): string {
  return tokenColor(chartColorToken(item, palette, automatic), `var(--reddb-color-series-${item.series ?? 1})`);
}
/** Supply token colors to models whose renderers already consume seriesColor. */
export function automaticChartColors<T extends { id: string; color?: ColorToken; series?: number }>(items: readonly T[]): T[] {
  const automatic = automaticChartPalette(items);
  return items.map(item => ({ ...item, color: chartColorToken(item, undefined, automatic) }));
}

/** Named palette presets that re-theme every chart inside a dashboard scope via CSS cascade. */
export type ChartColorPreset = "series" | "brand" | "theme" | "monochrome";

/** Canonical semantic tokens for primary, brand, and secondary chart accents. */
export const BRAND_COLOR_TOKEN: ColorToken = "--reddb-color-brand-primary";
export const PRIMARY_COLOR_TOKEN: ColorToken = "--reddb-color-primary";
export const SECONDARY_COLOR_TOKEN: ColorToken = "--reddb-color-series-2";

/**
 * Resolves either a CSS custom property (`ColorToken`, e.g. `"--reddb-color-brand-primary"`)
 * or an already-resolved CSS color expression (`"var(...)"`), falling back to a DS series token.
 */
export function resolveChartColor(color: string | undefined, fallback: string): string {
  if (!color) return fallback;
  if (color.startsWith("--")) {
    return tokenColor(color as ColorToken, fallback);
  }
  return color;
}

/**
 * Returns scoped CSS custom-property overrides (`--reddb-color-series-1..6`) for a
 * {@link ChartColorPreset}. Apply to a `DashboardGrid` or wrapper so all descendant
 * charts inherit Brand, Theme (primary/feedback), or Monochrome palettes automatically.
 */
export function chartPresetStyleObject(preset: ChartColorPreset = "series"): Readonly<Record<string, string>> {
  switch (preset) {
    case "brand":
      return {
        "--reddb-color-series-1": "var(--reddb-color-brand-primary)",
        "--reddb-color-series-2": "color-mix(in srgb, var(--reddb-color-brand-primary) 72%, var(--reddb-color-foreground))",
        "--reddb-color-series-3": "var(--reddb-color-brand-hover, var(--reddb-color-brand-primary))",
        "--reddb-color-series-4": "color-mix(in srgb, var(--reddb-color-brand-primary) 58%, var(--reddb-color-feedback-warning-fill))",
        "--reddb-color-series-5": "color-mix(in srgb, var(--reddb-color-brand-primary) 46%, var(--reddb-color-ink-muted))",
        "--reddb-color-series-6": "color-mix(in srgb, var(--reddb-color-brand-primary) 34%, var(--reddb-color-foreground))",
      };
    case "theme":
      return {
        "--reddb-color-series-1": "var(--reddb-color-primary)",
        "--reddb-color-series-2": "var(--reddb-color-feedback-info-fill)",
        "--reddb-color-series-3": "var(--reddb-color-feedback-success-fill)",
        "--reddb-color-series-4": "var(--reddb-color-feedback-warning-fill)",
        "--reddb-color-series-5": "var(--reddb-color-feedback-danger-fill)",
        "--reddb-color-series-6": "var(--reddb-color-ink-muted)",
      };
    case "monochrome":
      return {
        "--reddb-color-series-1": "var(--reddb-color-foreground)",
        "--reddb-color-series-2": "color-mix(in srgb, var(--reddb-color-foreground) 78%, var(--reddb-color-background))",
        "--reddb-color-series-3": "color-mix(in srgb, var(--reddb-color-foreground) 62%, var(--reddb-color-background))",
        "--reddb-color-series-4": "var(--reddb-color-ink-muted)",
        "--reddb-color-series-5": "color-mix(in srgb, var(--reddb-color-ink-muted) 72%, var(--reddb-color-background))",
        "--reddb-color-series-6": "color-mix(in srgb, var(--reddb-color-ink-muted) 52%, var(--reddb-color-background))",
      };
    default:
      return {};
  }
}

/** Serializes {@link chartPresetStyleObject} as an inline style string for Svelte templates. */
export function chartPresetStyleVars(preset: ChartColorPreset = "series"): string | undefined {
  const entries = Object.entries(chartPresetStyleObject(preset));
  if (entries.length === 0) return undefined;
  return entries.map(([k, v]) => `${k}:${v}`).join(";");
}
