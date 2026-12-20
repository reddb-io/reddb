// ControlGroup's public appearance seam. Its gap resolves through the local
// Density scope; orientation changes arrangement, never an appearance axis.
// The whole recipe is the Spec's (control-group.spec.json): the web adds nothing.

import { CONTROL_GROUP_SPEC_ORIENTATION_OPTIONS, controlGroupSpec } from "./control-group.spec-recipe";
import { tv, type VariantProps } from "./tv";

export const controlGroup = tv({ extend: controlGroupSpec });

export const CONTROL_GROUP_ORIENTATIONS = [...CONTROL_GROUP_SPEC_ORIENTATION_OPTIONS] as const;
export type ControlGroupOrientation = (typeof CONTROL_GROUP_ORIENTATIONS)[number];

export type ControlGroupVariants = VariantProps<typeof controlGroup>;
