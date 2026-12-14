import { createContext } from "svelte";
import { createDashboardFilters, type DashboardFilterStore } from "./core/dashboard-filters";

/** Declare a typed scope once. Each call to provide during component setup creates a new dashboard. */
export function createDashboardFilterScope<T>() {
  const [useFilters, setFilters] = createContext<DashboardFilterStore<T>>();
  return { provide: (initial: T) => setFilters(createDashboardFilters(initial)), useFilters };
}
