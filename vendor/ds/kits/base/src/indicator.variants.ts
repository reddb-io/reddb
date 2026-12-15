import { tv, type VariantProps } from "./tv";

export const INDICATOR_POSITIONS = [
  "top-start",
  "top-center",
  "top-end",
  "middle-start",
  "middle-end",
  "bottom-start",
  "bottom-center",
  "bottom-end",
] as const;
export type IndicatorPosition = (typeof INDICATOR_POSITIONS)[number];

const POSITION: Record<IndicatorPosition, { marker: string }> = {
  "top-start": { marker: "start-0 top-0 -translate-x-1/2 -translate-y-1/2" },
  "top-center": { marker: "start-1/2 top-0 -translate-x-1/2 -translate-y-1/2" },
  "top-end": {
    marker:
      "end-[var(--reddb-composition-indicator-end,0px)] top-[var(--reddb-composition-indicator-top,0px)] translate-x-[var(--reddb-composition-indicator-x,50%)] -translate-y-[var(--reddb-composition-indicator-y,50%)]",
  },
  "middle-start": { marker: "start-0 top-1/2 -translate-x-1/2 -translate-y-1/2" },
  "middle-end": { marker: "end-0 top-1/2 translate-x-1/2 -translate-y-1/2" },
  "bottom-start": { marker: "bottom-0 start-0 -translate-x-1/2 translate-y-1/2" },
  "bottom-center": { marker: "bottom-0 start-1/2 -translate-x-1/2 translate-y-1/2" },
  "bottom-end": { marker: "bottom-0 end-0 translate-x-1/2 translate-y-1/2" },
};

export const indicator = tv({
  slots: {
    root: "relative inline-flex",
    marker: "absolute z-[var(--reddb-composition-indicator-z,var(--reddb-layer-raised))] inline-flex",
  },
  variants: { position: POSITION },
  defaultVariants: { position: "top-end" },
});

export type IndicatorVariants = VariantProps<typeof indicator>;
