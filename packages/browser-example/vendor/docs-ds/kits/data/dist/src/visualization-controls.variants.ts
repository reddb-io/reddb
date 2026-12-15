import { tv } from "@reddb-io/design-system/base/recipes";
import { slider } from "@reddb-io/design-system/base/recipes";
import { frameControlClasses } from "./internal/frame-control-classes";

/** Native chart controls share Base geometry and Density's pointer floor. */
export const visualizationControls = tv({
  slots: {
    root: "mt-[var(--reddb-spatial-gap-md)] flex min-w-0 flex-wrap items-center gap-[var(--reddb-spatial-gap-md)] text-caption",
    field:
      "flex min-w-0 max-w-full flex-[1_1_24ch] items-center gap-[var(--reddb-spatial-gap-sm)]",
    range: slider().control({ class: "min-w-0 flex-1" }),
    ...frameControlClasses,
  },
});
