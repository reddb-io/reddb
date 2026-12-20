// Generated from packages/catalogue/specs/app/action-panel.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const actionPanelSpec = tv({
  slots: {
    root: "min-w-0 w-full",
    content: "flex flex-col gap-[var(--reddb-spatial-gap-md)]",
    actions: "flex flex-row flex-wrap items-center justify-end gap-[var(--reddb-spatial-gap-md)] w-full",
  },
});

export type ActionPanelSpecVariants = VariantProps<typeof actionPanelSpec>;
