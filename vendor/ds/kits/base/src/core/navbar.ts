import type { LogoSurface } from "../logo.marks";

export type NavbarCollapse = "responsive" | "expanded" | "collapsed";
export type NavbarAlign = "start" | "center";
export const NAVBAR_ALIGNMENTS = ["start", "center"] as const satisfies readonly NavbarAlign[];
export const NAVBAR_COLLAPSE = ["responsive", "expanded", "collapsed"] as const satisfies readonly NavbarCollapse[];
export interface NavbarArrangements { rail: boolean; compact: boolean }
/** Decide arrangements without consulting viewport state in JavaScript. */
export function arrangements(collapse: NavbarCollapse): NavbarArrangements { return { rail: collapse !== "collapsed", compact: collapse !== "expanded" }; }

/** Destination and local surface for the Navbar's standard Logo. */
export interface NavbarLogo {
  /** Destination of the Logo link. Omit to show a static Mark. */
  href?: string;
  /** Accessible name for a linked Logo. Defaults to the Logo's home label. */
  label?: string;
  /** Surface behind the Mark when it differs from the document Color Scheme. */
  on?: LogoSurface;
  /** Application routing handler for a linked Logo. */
  onselect?: (event: MouseEvent) => void;
}

// The horizontal Mark and its licensed clearspace fit the smallest masthead row.
export const NAVBAR_LOGO_SYMBOL_PX = 20;

// A product's compact brand: the symbol at the Brand's minimum, so with its
// clearspace (16 + 2 × 4 = 24px) a title bar holds row-md, 28px at Tiny.
export const NAVBAR_PRODUCT_SYMBOL_PX = 16;

export function navbarLogo(logo: boolean | NavbarLogo): NavbarLogo | undefined {
  return logo === true ? {} : logo || undefined;
}

export interface NavbarLink {
  id: string;
  label: string;
  href?: string;
  current?: boolean | "page" | "step" | "location" | "date" | "time" | "true";
  active?: boolean;
  disabled?: boolean;
  onselect?: () => void;
}
