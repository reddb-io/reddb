// Tabs' token-only appearance seam; Bits UI owns selection and roving focus.
import { BUTTON_STILL, type ButtonSize } from "./button.variants";
import { tabsSpec } from "./tabs.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export interface TabItem {
  value: string;
  label: string;
  disabled?: boolean;
  /**
   * A visible eyebrow heading the run of tabs that share it, such as `Request` and `Response`
   * in a vertical nav. Tabs stay one list in reading order; the label is presentational.
   */
  group?: string;
}

export const tabs = tv({
  // The Spec owns the rows, their gap, the list and trigger heights, each
  // size's trigger inset and type role, the panel inset and how a filled Tabs
  // hands its panel the height left. The web keeps the rule under the list
  // and the selection language.
  extend: tabsSpec,
  slots: {
    root: "",
    inner: "",
    header: "border-b border-muted",
    list: "border-b border-muted",
    // The active tab wears the shared selection language (DESIGN.md,
    // "Interactive states"): a neutral surface, full-weight ink, and a 2px
    // ink underline on the edge it shares with the list's rule. Every
    // trigger carries the same 2px edge — transparent until active — so
    // selecting a tab moves nothing.
    trigger: [
      "-mb-px shrink-0 rounded-b-none border-0 border-b-2 border-transparent",
      // A tab squashes when pressed but never lifts: a lifted tab jumped away
      // from the pointer reaching for it.
      `transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach ${BUTTON_STILL}`,
      "data-[state=active]:border-foreground data-[state=active]:bg-state-selected",
      "data-[state=active]:font-medium data-[state=active]:text-foreground",
      // An inactive label is regular weight, as in GPUI: Button's own medium
      // would leave weight unable to mark the active tab.
      "data-[state=inactive]:font-regular data-[state=inactive]:text-ink-muted",
    ].join(" "),
    // The Eyebrow heading a run of tabs; the Spec owns its role, its subtle
    // ink and the inset that starts its text where the labels under it start.
    group: "uppercase select-none",
    // The panel shown by a switch follows the edge in from that side
    // (`core/tabs-panel-motion`), so it carries no entrance of its own.
    content: "focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
  },
  variants: {
    // How the selection is drawn. `underline`, the default, is the shared
    // selection language above. `text` is the quiet strip of a dense tool:
    // no rule under the list and no selected surface; only the active
    // label's full ink and weight mark it. A vertical `text` nav keeps the
    // rule beside its column (compound below).
    variant: {
      underline: {},
      text: {
        header: "border-b-0",
        list: "border-b-0",
        trigger: "mb-0 border-b-0 data-[state=active]:bg-transparent",
      },
    },
    // The active label of the quiet `text` strip inside a quiet region
    // (Application at Tiny): the red copy role, the one mark a dense tool's
    // strip keeps. Text only, never a red fill, outline or edge; the role holds
    // 4.5:1 on every ground. Tabs.svelte and Tabs.tsx set it.
    accent: {
      true: { trigger: "data-[state=active]:text-accent-copy" },
      false: {},
    },
    // A vertical Tabs is a left-aligned nav beside its panel: the Spec turns
    // the rows into a column and starts each label at its inset; the web
    // moves the rule and the active edge to the list's inline end.
    orientation: {
      horizontal: {},
      vertical: {
        list: "shrink-0 border-b-0 border-e border-muted",
        trigger: "mb-0 -me-px rounded-md rounded-e-none border-b-0 border-e-2",
        content: "min-w-0 flex-1",
      },
    },
    // Peers share a size: each trigger is a Button of the Tabs'
    // `size`, held to that step's control height, so a tablist sits level
    // with the actions and fields of the same size beside it.
    size: {
      "3xs": { trigger: "h-[var(--reddb-spatial-control-height-3xs)]" },
      "2xs": { trigger: "h-[var(--reddb-spatial-control-height-2xs)]" },
      xs: { trigger: "h-[var(--reddb-spatial-control-height-xs)]" },
      sm: { trigger: "h-[var(--reddb-spatial-control-height-sm)]" },
      md: { trigger: "h-[var(--reddb-spatial-control-height-md)]" },
      lg: { trigger: "h-[var(--reddb-spatial-control-height-lg)]" },
      xl: { trigger: "h-[var(--reddb-spatial-control-height-xl)]" },
      "2xl": { trigger: "h-[var(--reddb-spatial-control-height-2xl)]" },
    },
    // What a tab list wider than its container does: `wrap`, the
    // default, adds lines; `scroll` keeps one line that scrolls, each tab whole.
    overflow: {
      wrap: {},
      scroll: { list: "flex-nowrap overflow-x-auto overscroll-x-contain [scrollbar-width:thin]", trigger: "shrink-0 whitespace-nowrap focus-visible:-outline-offset-2" },
    },
  },
  compoundVariants: [
    // The quiet horizontal strip has no resting surface, so its first label
    // sits on the content line: the list leading its row pulls back by its
    // step's trigger inset (the Spec's paddingX), and the hover surfaces hang
    // into the gutter. A list after a `leading` element keeps its place.
    { variant: "text", orientation: "horizontal", size: "3xs", class: { list: "first:-ms-[var(--reddb-spatial-gap-sm)]" } },
    { variant: "text", orientation: "horizontal", size: "2xs", class: { list: "first:-ms-[var(--reddb-spatial-gap-sm)]" } },
    { variant: "text", orientation: "horizontal", size: "xs", class: { list: "first:-ms-[var(--reddb-spatial-gap-md)]" } },
    { variant: "text", orientation: "horizontal", size: "sm", class: { list: "first:-ms-[var(--reddb-spatial-inset-sm)]" } },
    { variant: "text", orientation: "horizontal", size: "md", class: { list: "first:-ms-[var(--reddb-spatial-inset-md)]" } },
    { variant: "text", orientation: "horizontal", size: "lg", class: { list: "first:-ms-[var(--reddb-spatial-inset-lg)]" } },
    { variant: "text", orientation: "horizontal", size: "xl", class: { list: "first:-ms-[var(--reddb-spatial-inset-lg)]" } },
    { variant: "text", orientation: "horizontal", size: "2xl", class: { list: "first:-ms-[var(--reddb-spatial-inset-lg)]" } },
    // A quiet vertical nav draws no active edge, but keeps the list's rule:
    // the nav is its own column beside the panel, as GPUI draws it.
    { orientation: "vertical", variant: "text", class: { trigger: "me-0 border-e-0" } },
    // A vertical nav runs at a list's pitch: from 2xs to md each trigger is
    // held to the row height of its step, the Spec's minimum, as GPUI's is.
    { orientation: "vertical", size: "2xs", class: { trigger: "h-[var(--reddb-spatial-row-2xs)]" } },
    { orientation: "vertical", size: "xs", class: { trigger: "h-[var(--reddb-spatial-row-xs)]" } },
    { orientation: "vertical", size: "sm", class: { trigger: "h-[var(--reddb-spatial-row-sm)]" } },
    { orientation: "vertical", size: "md", class: { trigger: "h-[var(--reddb-spatial-row-md)]" } },
  ],
  defaultVariants: { size: "sm", overflow: "wrap", fill: false, variant: "underline", orientation: "horizontal", accent: false },
}, typeRoleMerge);

export type TabsVariants = VariantProps<typeof tabs>;
/** A Tabs' size, relative to Density: Button's and the fields' eight steps, `3xs` to `2xl`. */
export type TabsSize = NonNullable<TabsVariants["size"]>;
export const TABS_SIZES = ["3xs", "2xs", "xs", "sm", "md", "lg", "xl", "2xl"] as const satisfies readonly TabsSize[];
/** How a Tabs draws its selection: `underline` (default) or the quiet `text`. */
export type TabsVariant = NonNullable<TabsVariants["variant"]>;
export const TABS_VARIANTS = ["underline", "text"] as const satisfies readonly TabsVariant[];
/** The Button size a trigger draws on: the same step, since Button draws all eight. */
export const tabsButtonSize = (size: TabsSize): ButtonSize => size;
