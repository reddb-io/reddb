// Generated from packages/catalogue/specs/base/notification.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const notificationSpec = tv(
  {
    slots: {
      root: "flex flex-row items-start gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] min-w-0 w-full rounded-md border border-transparent",
      copy: "flex flex-col gap-[var(--reddb-spatial-gap-sm)] min-w-0 flex-1",
      title: "text-body font-medium",
      description: "text-caption",
      dismiss: "shrink-0",
    },
  },
  typeRoleMerge,
);

export type NotificationSpecVariants = VariantProps<typeof notificationSpec>;
