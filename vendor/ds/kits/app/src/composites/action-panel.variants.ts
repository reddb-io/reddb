import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { actionPanelSpec } from "./action-panel.spec-recipe";

// The content column and the actions row are the Spec's (action-panel.spec.json);
// the Card owns the frame. Only the heading's alignment belongs to the web.
export const actionPanel = tv({
  extend: actionPanelSpec,
  slots: {
    heading: "items-start pb-0",
  },
});

export type ActionPanelVariants = VariantProps<typeof actionPanel>;
