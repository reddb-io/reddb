// EmptyState's appearance is one coordinated slot contract. The size axis
// changes typography and Density-owned space together; bordered only decides
// whether the otherwise empty region needs to draw its own boundary.
// The Spec (empty-state.spec.json) owns the column, the dashed boundary, the
// sizes and every ink; the web adds the prose measure and the hint's and
// actions' fixed insets, which the Spec's vocabulary does not carry.
import { EMPTY_STATE_SPEC_SIZE_OPTIONS, emptyStateSpec } from "./empty-state.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const emptyState = tv({
  extend: emptyStateSpec,
  slots: {
    root: "",
    media: "",
    title: "",
    description: "max-w-prose",
    hint: "max-w-full px-2 py-1",
    actions: "pt-1",
  },
}, typeRoleMerge);

export type EmptyStateVariants = VariantProps<typeof emptyState>;
export type EmptyStateSize = (typeof EMPTY_STATE_SPEC_SIZE_OPTIONS)[number];
export const EMPTY_STATE_SIZES: readonly EmptyStateSize[] = EMPTY_STATE_SPEC_SIZE_OPTIONS;
