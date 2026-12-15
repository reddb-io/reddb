export const frameControlClasses = {
  action:
    "inline-flex min-h-[var(--reddb-spatial-control-height-sm)] min-w-[var(--reddb-spatial-target-min)] max-w-full items-center wrap-break-word",
  summary: "min-h-[var(--reddb-spatial-control-height-sm)] content-center",
} as const;

/** The same pointer floor applies when a chart action appears after selection. */
export const chartActionTarget = "min-h-[var(--reddb-spatial-target-min)] min-w-[var(--reddb-spatial-target-min)]";
