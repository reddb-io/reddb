// RadioGroup's public option shape and token-only appearance seam.
//
// Each radio is drawn exactly as a Checkbox is (see checkbox.variants): the
// native input is a control-height pointer target that draws nothing, and a
// glyph-sized round box and dot after it follow its state through `peer-*`.
// A disabled option dims its control and steps its label to secondary ink.

import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";
import { checkbox, choiceBox } from "./checkbox.variants";
import { fieldset } from "./fieldset.variants";
import { radioGroupSpec } from "./radio-group.spec-recipe";

export interface RadioGroupOption {
  /** Native submitted value for this choice. */
  value: string;
  /** Caller-owned visible label. */
  label: string;
  /** Supporting text, including the reason an unavailable choice cannot be selected. */
  description?: string;
  /** Removes only this option from interaction and submission. */
  disabled?: boolean;
}

const choice = checkbox();

// The Spec (radio-group.spec.json) owns the resting geometry: the list and
// option rhythm, the option's label role, the target square, the round box
// at rest, the description's role and ink, and the cards' frame and label.
// The box keeps the web's `bg-background`, the page ground GPUI's `canvas`
// (the Spec's `base`) draws, through `choiceBox`.
export const radioGroup = tv({
  extend: radioGroupSpec,
  slots: {
    root: fieldset().root(),
    option: "cursor-pointer has-disabled:cursor-not-allowed has-disabled:text-ink-muted",
    choice: choice.root(),
    control: choice.control(),
    box: [choiceBox, "rounded-full"].join(" "),
    dot: [
      "pointer-events-none invisible scale-0 col-start-1 row-start-1 peer-checked:visible peer-checked:scale-100",
      // The dot grows in place, on the pop spring.
      "transition-[transform,scale,opacity] duration-[calc(var(--reddb-motion-pop-duration)*var(--reddb-motion-tempo,1))] ease-[var(--reddb-motion-pop)]",
      "size-[calc(var(--reddb-spatial-icon-size-md)*0.4)] rounded-full bg-on-primary",
      "forced-colors:hidden",
    ].join(" "),
  },
  variants: {
    variant: {
      list: {},
      cards: {
        root: "@container/radio-cards",
        list: "grid-cols-1 @lg/radio-cards:grid-cols-2",
        option: "transition-[transform,translate,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] hover:translate-y-[var(--reddb-motion-hover-lift)] reddb-lift-reach active:translate-y-0 active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach has-checked:bg-state-selected has-checked:border-foreground has-disabled:cursor-not-allowed has-disabled:opacity-50 hover:bg-state-hover has-checked:hover:bg-state-selected active:bg-state-pressed",
      },
    },
  },
}, typeRoleMerge);

export type RadioGroupVariants = VariantProps<typeof radioGroup>;
