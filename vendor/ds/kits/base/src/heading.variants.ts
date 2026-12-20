// Heading: a document level and a type role, decided separately.
//
// The level is the outline (`h1`…`h6`); the role is the look, and it is one of
// the Theme's heading roles. Every size, line height, tracking and weight
// comes from the role's own text utility, so a Marketing island renders
// larger type than the Application page around it without the Heading
// knowing either direction exists.
import { HEADING_SPEC_ROLE_OPTIONS, headingSpec } from "./heading.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

// The roles and the ink are the Spec's (heading.spec.json). Balancing the
// lines is the web's own: it has no counterpart outside CSS.
export const heading = tv({ extend: headingSpec, base: "text-balance" }, typeRoleMerge);

export type HeadingVariants = VariantProps<typeof heading>;
export type HeadingRole = NonNullable<HeadingVariants["role"]>;
export const HEADING_ROLES = [...HEADING_SPEC_ROLE_OPTIONS] as readonly HeadingRole[];
export const HEADING_LEVELS = [1, 2, 3, 4, 5, 6] as const;
export type HeadingLevel = (typeof HEADING_LEVELS)[number];

/** The role a level reads as when none is chosen: a page title, then section headings. */
export function defaultHeadingRole(level: HeadingLevel): HeadingRole {
  return level === 1 ? "title" : "heading";
}
