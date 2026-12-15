// Portable CSV / JSON / SVG export helpers for VizFrame (ADR 0065).

export interface VizTableRow {
  readonly label: string;
  readonly values: Readonly<Record<string, string | number>>;
}

export function vizTableColumns(rows: readonly VizTableRow[]): string[] {
  const seen = new Set<string>();
  const cols: string[] = [];
  for (const row of rows) {
    for (const key of Object.keys(row.values)) {
      if (!seen.has(key)) {
        seen.add(key);
        cols.push(key);
      }
    }
  }
  return cols;
}

function escapeCsvCell(raw: string | number | undefined): string {
  const str = raw === undefined ? "" : String(raw);
  if (/[",\r\n]/.test(str)) return `"${str.replace(/"/g, '""')}"`;
  return str;
}

export function serializeVizCsv(rows: readonly VizTableRow[], labelHeader = "Label"): string {
  const cols = vizTableColumns(rows);
  const header = [labelHeader, ...cols].map(escapeCsvCell).join(",");
  const lines = rows.map((row) =>
    [row.label, ...cols.map((col) => row.values[col])].map(escapeCsvCell).join(","),
  );
  return [header, ...lines].join("\n");
}

export function downloadTextFile(filename: string, content: string, mimeType: string): void {
  if (typeof document === "undefined" || typeof URL === "undefined") return;
  const blob = new Blob([content], { type: mimeType });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  a.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

export function exportStageSvg(stage: HTMLElement | null | undefined, filename: string): boolean {
  if (!stage) return false;
  const svg = stage.querySelector("svg");
  if (!svg) return false;
  const clone = svg.cloneNode(true) as SVGSVGElement;
  if (!clone.getAttribute("xmlns")) {
    clone.setAttribute("xmlns", "http://www.w3.org/2000/svg");
  }
  downloadTextFile(filename, new XMLSerializer().serializeToString(clone), "image/svg+xml;charset=utf-8");
  return true;
}

export function slugifyFilename(title: string, ext: string): string {
  const slug = title
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-|-$/g, "");
  return `${slug || "visualization"}.${ext}`;
}
