import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

const LAYOUT = {
  /** Readable focused column for Profile, Organization, Billing, and Settings pages. */
  settings: {
    inner: "max-w-4xl gap-[var(--reddb-spatial-layout-gap-md)]",
    body: "flex flex-col gap-[var(--reddb-spatial-layout-gap-md)]",
  },
  /** Wide workspace column for DataTable resource lists, filters, and drawers. */
  list: {
    inner: "max-w-6xl gap-[var(--reddb-spatial-layout-gap-md)]",
    body: "flex flex-col gap-[var(--reddb-spatial-layout-gap-md)]",
  },
  /** Full-bleed dense layout for real-time KPIs, charts, and NOC wallboards. */
  dashboard: {
    inner: "max-w-none gap-[var(--reddb-spatial-layout-gap-sm)]",
    body: "flex flex-col gap-[var(--reddb-spatial-layout-gap-sm)]",
  },
  /** Wide entity workspace with main cards on the left and an optional right inspector rail. */
  detail: {
    inner: "max-w-6xl gap-[var(--reddb-spatial-layout-gap-md)]",
    body: "grid grid-cols-1 items-start gap-[var(--reddb-spatial-layout-gap-md)]",
  },
} as const;

export const pageFrame = tv(
  {
    slots: {
      root: "@container/page w-full min-w-0 px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-lg)] text-foreground",
      inner: "mx-auto flex w-full min-w-0 flex-col",
      header: "border-b border-muted pb-[var(--reddb-spatial-inset-md)]",
      body: "min-w-0",
      main: "flex min-w-0 flex-col gap-[var(--reddb-spatial-layout-gap-md)]",
      aside: "flex min-w-0 flex-col gap-[var(--reddb-spatial-layout-gap-md)]",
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
      {
        layout: "dashboard",
        class: {
          root: "px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-inset-md)]",
          main: "gap-[var(--reddb-spatial-layout-gap-sm)]",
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
