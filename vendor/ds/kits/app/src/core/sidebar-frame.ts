import { sidebarPanel, type SidebarPanelSize } from "../composites/sidebar-panel.variants";
import { sidebarRail, type SidebarRailIndicator, type SidebarRailSize } from "../composites/sidebar-rail.variants";
import type { SidebarRailSizing } from "./contracts/sidebarrail";
import { panelWidth, sidebarPanelSurface } from "./sidebar-panel";
import { sidebarRailSizing, sidebarRailStyle } from "./sidebar-rail-sizing";

/** HTML attributes for a static element: spread them, or write them into a template. */
export type SidebarFrame = Readonly<Record<string, string>>;

export interface SidebarRailFrameOptions extends SidebarRailSizing {
  /** As on SidebarRail. */
  size?: SidebarRailSize;
  /** As on SidebarRail. */
  indicator?: SidebarRailIndicator;
  /** As on SidebarRail. The frame assumes the labels fit; a rail too short for them narrows after it mounts. */
  showLabels?: boolean;
}

/**
 * The outer box of a SidebarRail, for the HTML a page shows before the rail
 * mounts. It carries the rail's own classes and markers, so the DS stylesheet
 * gives it the rail's width at every Density and nothing moves on mount.
 */
export function sidebarRailFrame({ size = "md", indicator = "bar", showLabels = false, ...sizing }: SidebarRailFrameOptions = {}): SidebarFrame {
  const style = sidebarRailStyle(sidebarRailSizing(sizing, showLabels).root);
  return {
    "data-sidebar-rail": "",
    "data-size": size,
    "data-indicator": indicator,
    ...(showLabels ? { "data-sidebar-rail-labels": "" } : {}),
    class: sidebarRail({ size, indicator, labelled: showLabels }).root(),
    ...(style ? { style } : {}),
  };
}

export interface SidebarPanelFrameOptions {
  /** As on SidebarPanel. */
  size?: SidebarPanelSize;
  /** As on SidebarPanel. */
  surface?: "base" | "sunken";
  /** The Theme of the region it sits in (`application`…), which picks the ground when `surface` is not set. */
  theme?: string;
}

/** The outer box of a resizable SidebarPanel at its first width, for the HTML a page shows before the panel mounts. */
export function sidebarPanelFrame({ size = "md", surface, theme }: SidebarPanelFrameOptions = {}): SidebarFrame {
  return {
    "data-sidebar-dock": "",
    class: sidebarPanel({ size, surface: sidebarPanelSurface(surface, theme) }).dock(),
    style: `width: ${panelWidth.initial}px;`,
  };
}
