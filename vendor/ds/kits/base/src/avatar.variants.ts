// Avatar's token-only appearance seam; image loading and fallback semantics
// remain in the component.
import { avatarSpec, type AvatarSpecVariants } from "./avatar.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

// The Spec holds the round, its surface and ink, each size's control step and
// type, and the centred fallback; the web keeps the image layer and the fill.
export const avatar = tv({
  extend: avatarSpec,
  slots: {
    root: "relative shrink-0",
    image: "absolute inset-0 size-full object-cover",
    fallback: "size-full",
  },
}, typeRoleMerge);

export type AvatarVariants = VariantProps<typeof avatar>;
export type AvatarSize = NonNullable<AvatarSpecVariants["size"]>;
export const AVATAR_SIZES = ["xs", "sm", "md", "lg"] as const satisfies readonly AvatarSize[];
