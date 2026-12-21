import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

/**
 * Token-backed people presentation around canonical content and media
 * contracts. A name is the Theme's heading role, a role and a bio the caption
 * and body roles.
 */
export const team = tv({
  slots: {
    root: "w-full",
    list: "list-none",
    member: "min-w-0",
    card: "h-full",
    relationship: "min-w-0",
    details: "min-w-0",
    name: "m-0 text-heading text-foreground",
    role: "m-0 text-caption text-ink-muted",
    bio: "m-0 text-caption text-foreground",
  },
}, typeRoleMerge);

export type TeamVariants = VariantProps<typeof team>;
