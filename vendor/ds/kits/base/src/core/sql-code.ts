import type { CodeToken, CodeTokenizer } from "../code-block.variants";

const KEYWORDS = new Set(
  `select from where join left right inner outer full cross on and or not in as order by group having limit offset
   desc asc distinct count sum avg min max case when then else end is null true false like ilike between with recursive
   union all intersect except explain analyze create table view if exists primary foreign key references unique check
   default insert into values update set delete returning begin commit rollback cast alter drop truncate index over
   partition rows preceding following row current column constraint using
   document kv config vault put get graph node edge shortest_path algorithm vector dim metric search
   similar to mode exact timeseries metrics hypertable time_column chunk_interval queue work push lpush
   events hll sketch filter add upsert grant revoke deny`.split(/\s+/),
);

const TYPES = new Set(
  `int integer smallint bigint serial float double real decimal numeric boolean bool text varchar char uuid json jsonb
   blob bytea date time timestamp timestamptz interval money currency country2 country3 geopoint ipaddr port`.split(/\s+/),
);

const PATTERN =
  /--[^\r\n]*|\/\*[\s\S]*?(?:\*\/|$)|'(?:''|[^'])*(?:'|$)|"(?:""|[^"])*(?:"|$)|(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?|[\p{L}_][\p{L}\p{M}\p{N}_$]*|::|\s+|[\s\S]/gu;

/**
 * SQL as RedDB speaks it: the standard statements plus documents, key-value,
 * graphs, vectors, queues and time series. General SQL grammars leave those
 * commands and the engine's own types (`IPADDR`, `PORT`, `MONEY`) as plain text.
 *
 * A type name colours only where a type can stand, after a column's name, `AS`
 * or `::`, so a column that shares its name (`port PORT`) stays plain.
 */
export const sqlCodeGrammar: CodeTokenizer = {
  tokenize(source: string): readonly CodeToken[] {
    const tokens: { kind: string; value: string }[] = [];
    // The last token that is neither a space nor a comment.
    let previous = "";
    let typePosition = false;
    for (const [value] of source.matchAll(PATTERN)) {
      const word = value.toLowerCase();
      let kind = "text";
      if (value.startsWith("--") || value.startsWith("/*")) kind = "comment";
      else if (value[0] === "'" || value[0] === '"') kind = "string";
      else if (/^(?:\d|\.\d)/.test(value)) kind = "number";
      // A name after `.` is a field (`r.from`), never a keyword.
      else if (previous !== ".") {
        if (typePosition && TYPES.has(word)) kind = "type";
        else if (KEYWORDS.has(word)) kind = "keyword";
      }
      if (kind !== "comment" && /\S/.test(value)) {
        previous = value;
        typePosition = word === "as" || value === "::" || value[0] === '"' || (kind === "text" && /^[\p{L}_]/u.test(value));
      }
      const last = tokens.at(-1);
      if (kind === "text" && last?.kind === "text") last.value += value;
      else tokens.push({ kind, value });
    }
    return tokens;
  },
};
