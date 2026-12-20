// Generated from packages/catalogue/specs/app/node-badge.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const nodeBadgeSpec = tv(
  {
    slots: {
      root: "inline-flex flex-row items-center gap-[var(--reddb-spatial-gap-md)] rounded-full border border-muted text-caption",
      dot: "shrink-0 rounded-full",
      name: "text-foreground font-code",
      status: "",
    },
    variants: {
      status: {
        online: {},
        degraded: {},
        offline: {},
        unknown: {
          dot: "bg-transparent border border-control-edge",
        },
      },
      labelled: {
        true: {
          status: "text-ink-muted",
        },
        false: {},
      },
    },
    defaultVariants: {
      status: "unknown",
      labelled: true,
    },
  },
  typeRoleMerge,
);

export type NodeBadgeSpecVariants = VariantProps<typeof nodeBadgeSpec>;

export const NODE_BADGE_SPEC_STATUS_OPTIONS = ["online", "degraded", "offline", "unknown"] as const;
