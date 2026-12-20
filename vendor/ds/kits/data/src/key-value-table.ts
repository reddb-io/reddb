import type { KeyValueTableRow } from "./core/contracts/keyvaluetable";

/** Edits one row, keeping every other row and the order. */
export function patchKeyValueRow(
  rows: readonly KeyValueTableRow[],
  id: string,
  patch: Partial<Omit<KeyValueTableRow, "id">>,
): KeyValueTableRow[] {
  return rows.map((row) => (row.id === id ? { ...row, ...patch } : row));
}

/** Removes one row. */
export function removeKeyValueRow(rows: readonly KeyValueTableRow[], id: string): KeyValueTableRow[] {
  return rows.filter((row) => row.id !== id);
}

/** Appends an empty, enabled row whose id is not yet taken. */
export function appendKeyValueRow(rows: readonly KeyValueTableRow[]): KeyValueTableRow[] {
  const taken = new Set(rows.map((row) => row.id));
  let n = rows.length + 1;
  while (taken.has(`row-${n}`)) n += 1;
  return [...rows, { id: `row-${n}`, name: "", value: "", enabled: true }];
}

/** The accessible name of a row's controls: its name, or its position while the name is empty. */
export function keyValueRowName(row: KeyValueTableRow, index: number): string {
  return row.name.trim() || `row ${index + 1}`;
}
