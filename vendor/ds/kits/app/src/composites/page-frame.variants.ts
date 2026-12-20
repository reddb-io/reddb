import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { pageFrameSpec } from "./page-frame.spec-recipe";

// The Spec owns the padding, the column and its Density rhythm, the header's
// bottom rule and the main and aside columns. The web adds what the Spec's
// vocabulary does not carry: the page container query, each archetype's
// measure and the detail inspector's grid track.
const LAYOUT = {
  /** Readable focused column for Profile, Organization, Billing, and Settings pages. */
  settings: {
    inner: "max-w-4xl",
  },
  /** Wide workspace column for DataTable resource lists, filters, and drawers. */
  list: {
    inner: "max-w-6xl",
  },
  /** Full-bleed dense layout for real-time KPIs, charts, and NOC wallboards. */
  dashboard: {
    inner: "max-w-none",
  },
  /** Wide entity workspace with main cards on the left and an optional right inspector rail. */
  detail: {
    inner: "max-w-6xl",
    body: "grid-cols-1 items-start",
  },
} as const;

export const pageFrame = tv(
  {
    extend: pageFrameSpec,
    slots: {
      root: "@container/page",
      inner: "mx-auto",
      header: "",
      body: "",
      main: "",
      aside: "",
    },
    variants: {
      layout: LAYOUT,
      hasAside: {
        true: {},
        false: {},
      },
    },
    compoundVariants: [
      {
        layout: "detail",
        hasAside: true,
        class: {
          body: "@5xl/page:grid-cols-[minmax(0,1fr)_minmax(18rem,22rem)]",
        },
      },
    ],
    defaultVariants: {
      layout: "settings",
      hasAside: false,
    },
  },
  typeRoleMerge,
);

export type PageFrameVariants = VariantProps<typeof pageFrame>;
