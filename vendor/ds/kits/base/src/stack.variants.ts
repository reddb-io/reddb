// Stack's public appearance seam: one flow, in either direction, whose child
// to child rhythm is the Stack's own and is drawn from a Density
// role at every tier:
//   - sm | md | lg — the component tier, for the parts of one thing;
//   - layout-sm | layout-md | layout-lg — the layout tier, between fields,
//     stacked groups, and a group's heading and its content;
//   - section — the section tier, between page sections.
// A caller places the Stack; it never re-spaces the Stack's children.
import {
  STACK_SPEC_ALIGN_OPTIONS,
  STACK_SPEC_DIRECTION_OPTIONS,
  STACK_SPEC_GAP_OPTIONS,
  STACK_SPEC_JUSTIFY_OPTIONS,
  stackSpec,
} from "./stack.spec-recipe";
import { tv, type VariantProps } from "./tv";

// The whole recipe is the Spec's (stack.spec.json): the flow, its five axes
// and their defaults. `column` stacks and `row` runs inline; `stretch` and
// `start` are the flex defaults; `wrap` lets children take a new line.
export const stack = tv({ extend: stackSpec });

export type StackVariants = VariantProps<typeof stack>;
export type StackGap = NonNullable<StackVariants["gap"]>;
export type StackDirection = NonNullable<StackVariants["direction"]>;
export type StackAlign = NonNullable<StackVariants["align"]>;
export type StackJustify = NonNullable<StackVariants["justify"]>;
export const STACK_GAPS = [...STACK_SPEC_GAP_OPTIONS] as readonly StackGap[];
export const STACK_DIRECTIONS = [...STACK_SPEC_DIRECTION_OPTIONS] as readonly StackDirection[];
export const STACK_ALIGNMENTS = [...STACK_SPEC_ALIGN_OPTIONS] as readonly StackAlign[];
export const STACK_JUSTIFICATIONS = [...STACK_SPEC_JUSTIFY_OPTIONS] as readonly StackJustify[];
