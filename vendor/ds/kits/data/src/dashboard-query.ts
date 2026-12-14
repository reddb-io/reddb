/** One single-valued dimension shared by a dashboard URL and its report requests. */
export interface DashboardQueryField {
  /** Allowed non-empty values, or a predicate for a calendar value or a dynamic ID. */
  readonly accepts: readonly string[] | ((value: string) => boolean);
  /** URL parameter when the API uses a different name from the dashboard field. */
  readonly param?: string;
}

/** Declare once per dashboard. The schema carries no request or tenant state. */
export function defineDashboardQuery<Key extends string>(fields: Record<Key, DashboardQueryField>) {
  type Query = Partial<Record<Key, string>>;
  const keys = Object.keys(fields) as Key[];
  const names = new Set<string>();
  for (const key of keys) {
    const name = fields[key].param ?? key;
    if (!name || names.has(name)) throw new TypeError(`Ambiguous dashboard parameter: ${name}`);
    names.add(name);
  }

  function validate(key: Key, value: string) {
    const { accepts } = fields[key];
    if (!(typeof accepts === "function" ? accepts(value) : accepts.includes(value))) {
      throw new RangeError(`Invalid dashboard filter: ${key}`);
    }
  }

  return {
    /** Read declared fields. An empty value clears that field. Reject ambiguous or invalid input. */
    read(params: URLSearchParams): Query {
      const entries: [Key, string][] = [];
      for (const key of keys) {
        const values = params.getAll(fields[key].param ?? key);
        if (values.length > 1) throw new RangeError(`Repeated dashboard filter: ${key}`);
        const value = values[0];
        if (value) {
          validate(key, value);
          entries.push([key, value]);
        }
      }
      return Object.fromEntries(entries) as Query;
    },
    /** Build fresh parameters in declaration order. Pass the fields supported by a particular report. */
    params(query: Query, supported: readonly Key[] = keys): URLSearchParams {
      const params = new URLSearchParams();
      for (const key of keys) {
        if (!supported.includes(key) || !Object.hasOwn(query, key)) continue;
        const value = query[key];
        if (value) {
          validate(key, value);
          params.set(fields[key].param ?? key, value);
        }
      }
      return params;
    },
  };
}
