/**
 * The four sizes of a Marketing section frame, relative to Density: each steps
 * the frame's block inset and the rhythm between its parts on the section and
 * layout roles. `md`, the default, is the section inset every frame had before
 * the size scale existed.
 */
export const MARKETING_SECTION_SIZES = ["xs", "sm", "md", "lg"] as const;
export type MarketingSectionSize = (typeof MARKETING_SECTION_SIZES)[number];
