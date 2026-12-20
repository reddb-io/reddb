// Generated from packages/catalogue/specs/base/heading.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const headingSpec = tv(
  {
    base: "text-foreground",
    variants: {
      role: {
        display: "text-display",
        title: "text-title",
        heading: "text-heading",
      },
    },
    defaultVariants: {
      role: "heading",
    },
  },
  typeRoleMerge,
);

export type HeadingSpecVariants = VariantProps<typeof headingSpec>;

export const HEADING_SPEC_ROLE_OPTIONS = ["display", "title", "heading"] as const;
