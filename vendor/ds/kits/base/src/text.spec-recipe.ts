// Generated from packages/catalogue/specs/base/text.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const textSpec = tv(
  {
    base: "",
    variants: {
      role: {
        body: "text-body",
        label: "text-label",
        code: "text-code",
        caption: "text-caption",
      },
      ink: {
        default: "text-foreground",
        muted: "text-ink-muted",
        hint: "text-ink-hint",
      },
    },
    defaultVariants: {
      role: "body",
      ink: "default",
    },
  },
  typeRoleMerge,
);

export type TextSpecVariants = VariantProps<typeof textSpec>;

export const TEXT_SPEC_ROLE_OPTIONS = ["body", "label", "code", "caption"] as const;
export const TEXT_SPEC_INK_OPTIONS = ["default", "muted", "hint"] as const;
