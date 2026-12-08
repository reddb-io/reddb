/** Immutable query values under edit and in use by dashboard views. */
export interface DashboardFilterSnapshot<T> {
  /** Query currently being edited by the filter controls. */
  readonly draft: T;
  /** Query used to load or derive all dashboard results. */
  readonly applied: T;
}

/** Own one store per mounted dashboard. Treat query values as immutable. */
export function createDashboardFilters<T>(initial: T) {
  let snapshot: DashboardFilterSnapshot<T> = { draft: initial, applied: initial };
  const listeners = new Set<(state: DashboardFilterSnapshot<T>) => void>();

  function publish(draft: T, applied: T) {
    if (Object.is(snapshot.draft, draft) && Object.is(snapshot.applied, applied)) return;
    snapshot = { draft, applied };
    for (const listener of listeners) listener(snapshot);
  }

  return {
    getSnapshot: () => snapshot,
    subscribe(listener: (state: DashboardFilterSnapshot<T>) => void) {
      listeners.add(listener);
      listener(snapshot);
      return () => { listeners.delete(listener); };
    },
    /** Stage the next query while the current results stay visible. */
    edit: (draft: T) => publish(draft, snapshot.applied),
    /** Commit the draft, or an explicit query for an immediate dashboard action. */
    apply: (query: T = snapshot.draft) => publish(query, query),
    /** Restore this provider's initial query. */
    clear: () => publish(initial, initial),
  };
}
export type DashboardFilterStore<T> = ReturnType<typeof createDashboardFilters<T>>;
