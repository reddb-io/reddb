import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { logoCloudSpec } from "./logo-cloud.spec-recipe";

/**
 * Token-backed logo presentation; brand artwork and every appearance axis stay caller-owned.
 *
 * The Spec (logo-cloud.spec.json) owns the geometry and the `size` scale: the
 * gap between logos and the block inset around each mark.
 */
export const logoCloud = tv({
  extend: logoCloudSpec,
  slots: {
    root: "list-none",
    target: "no-underline",
    mark: "pointer-events-none max-w-full",
  },
  defaultVariants: { size: "md" },
});

export type LogoCloudVariants = VariantProps<typeof logoCloud>;
