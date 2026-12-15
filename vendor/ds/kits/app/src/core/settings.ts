/** Preserve unrelated groups when toggling a filtered view. */
export function toggleSections(closed: readonly string[], visible: readonly string[]) {
  const keys = new Set(visible);
  const rest = closed.filter(id => !keys.has(id));
  return visible.every(id => closed.includes(id)) ? rest : [...rest, ...keys];
}

/** Search both section names and their saved values without mutating disclosure state. */
export function matchesSetting(query: string, values: readonly string[]) {
  const term = query.trim().toLowerCase();
  return !term || values.some(value => value.toLowerCase().includes(term));
}
