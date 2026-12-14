// The Toaster's region (ADR 0056): viewport-anchored page chrome (ADR 0021)
// that stacks transient Notifications. The region never takes the pointer;
// each toast does.
import { tv, type VariantProps } from "tailwind-variants";

export const toaster = tv({
  slots: {
    region: [
      "pointer-events-none fixed z-[var(--reddb-layer-toast)] flex max-h-dvh w-full max-w-[min(100%,24rem)] flex-col",
      "gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-md)]",
    ].join(" "),
    list: "m-0 flex list-none flex-col gap-[var(--reddb-spatial-gap-md)] p-0",
    item: "pointer-events-auto",
    detail: "m-0",
    action: "mt-[var(--reddb-spatial-gap-sm)]",
  },
  variants: {
    position: {
      "bottom-end": { region: "bottom-0 end-0" },
      "bottom-start": { region: "bottom-0 start-0" },
      "bottom-center": { region: "bottom-0 start-1/2 -translate-x-1/2" },
      "top-end": { region: "top-0 end-0" },
      "top-start": { region: "top-0 start-0" },
      "top-center": { region: "top-0 start-1/2 -translate-x-1/2" },
    },
  },
  defaultVariants: { position: "bottom-end" },
});

export type ToasterVariants = VariantProps<typeof toaster>;
export type ToasterPosition = NonNullable<ToasterVariants["position"]>;
export const TOASTER_POSITIONS = ["bottom-end", "bottom-start", "bottom-center", "top-end", "top-start", "top-center"] as const satisfies readonly ToasterPosition[];
