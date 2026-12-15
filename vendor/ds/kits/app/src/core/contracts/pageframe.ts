import type { BreadcrumbItem } from "@reddb-io/design-system/base";

export const PAGE_FRAME_LAYOUTS = ["settings", "list", "dashboard", "detail"] as const;
export type PageFrameLayout = (typeof PAGE_FRAME_LAYOUTS)[number];

/** Portable PageFrame properties shared by Svelte, React, and GPUI adapters. */
export interface PageFrameContract {
  /** The page title, rendered once as the root level-1 heading via PageHeading. */
  title: string;
  /** Optional supporting line under the page title. */
  description?: string;
  /** Canonical page archetype governing container width, vertical rhythm, and optional aside grid. Defaults to `settings`. */
  layout?: PageFrameLayout;
  /** Optional breadcrumb trail rendered above the page title. */
  breadcrumbs?: readonly BreadcrumbItem[];
  /** Accessible landmark label for the breadcrumb trail. Defaults to `"Breadcrumb"`. */
  breadcrumbsLabel?: string;
}
