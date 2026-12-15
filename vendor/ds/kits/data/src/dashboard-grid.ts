/** The enclosing panel, including a fullscreen wallboard, owns the available width. */
export const dashboardTracks = {
  4: "grid-cols-1 @min-[48rem]/dashboard:grid-cols-2 @min-[80rem]/dashboard:grid-cols-4",
  6: "grid-cols-1 @min-[48rem]/dashboard:grid-cols-3 @min-[80rem]/dashboard:grid-cols-6",
  12: "grid-cols-1 @min-[48rem]/dashboard:grid-cols-6 @min-[80rem]/dashboard:grid-cols-12",
} as const;

export function dashboardContainer(fullscreen: boolean): string {
  return fullscreen
    ? "@container/dashboard fixed inset-0 z-[var(--reddb-layer-modal)] h-dvh w-dvw overflow-y-auto bg-elevation-base-surface p-[var(--reddb-spatial-inset-sm)]"
    : "@container/dashboard w-full min-w-0";
}
