// Svelte context bridge for VizSyncGroup (ADR 0065).
import { getContext, setContext } from "svelte";
import { createVizSyncStore, type VizSyncSnapshot, type VizSyncStore } from "./core/viz-sync";

export { createVizSyncStore, type VizSyncSnapshot, type VizSyncStore };

const VIZ_SYNC_KEY = Symbol("reddb-viz-sync");

export function provideVizSync(store?: VizSyncStore): VizSyncStore {
  const instance = store ?? createVizSyncStore();
  setContext(VIZ_SYNC_KEY, instance);
  return instance;
}

export function useVizSync(): VizSyncStore | null {
  try {
    return getContext<VizSyncStore | undefined>(VIZ_SYNC_KEY) ?? null;
  } catch {
    return null;
  }
}
