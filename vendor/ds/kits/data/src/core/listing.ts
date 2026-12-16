type TableSort = { key: string; direction: "ascending" | "descending" };

export type Listing = {
  search: string;
  filters: Record<string, string[]>;
  minimum: number;
  sort: TableSort | null;
};
export type ListingSchema = {
  facets: readonly { key: string; options: readonly { value: string }[] }[];
  sortable: readonly string[];
  max: number;
};

export function emptyListing(): Listing {
  return { search: "", filters: {}, minimum: 0, sort: null };
}

/** Only declared fields and values can enter the shared state. Repeated keys mean OR. */
export function readListing(params: Pick<URLSearchParams, "get" | "getAll">, schema: ListingSchema): Listing {
  const filters: Listing["filters"] = Object.create(null);
  for (const facet of schema.facets) {
    const selected = new Set(params.getAll("f." + facet.key));
    const values = facet.options.map(option => option.value).filter(value => selected.has(value));
    if (values.length) filters[facet.key] = values;
  }
  const key = params.get("sort") ?? "";
  const direction = params.get("dir");
  const raw = params.get("min") ?? "";
  const minimum = /^\d+$/.test(raw) ? Number(raw) : 0;
  return {
    search: Array.from(params.get("q") ?? "").slice(0, 80).join(""),
    filters,
    minimum: Number.isSafeInteger(minimum) && minimum >= 0 && minimum <= schema.max ? minimum : 0,
    sort: schema.sortable.includes(key) && (direction === "ascending" || direction === "descending")
      ? { key, direction } : null,
  };
}

export function writeListing(source: Pick<URL, "href">, state: Listing, schema: ListingSchema): URL {
  const url = new URL(source.href);
  const params = url.searchParams;
  for (const key of ["q", "min", "sort", "dir", ...schema.facets.map(facet => "f." + facet.key)]) params.delete(key);
  if (state.search) params.set("q", Array.from(state.search).slice(0, 80).join(""));
  for (const { key, options } of schema.facets) {
    for (const { value } of options) {
      if (state.filters[key]?.includes(value)) params.append("f." + key, value);
    }
  }
  if (Number.isSafeInteger(state.minimum) && state.minimum > 0 && state.minimum <= schema.max) params.set("min", String(state.minimum));
  if (state.sort && schema.sortable.includes(state.sort.key) && ["ascending", "descending"].includes(state.sort.direction)) {
    params.set("sort", state.sort.key);
    params.set("dir", state.sort.direction);
  }
  return url;
}
