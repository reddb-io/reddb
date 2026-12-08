// Based on the DS red-ui query reference, shared by the playground and documentation.
import type { CodeFieldGrammar, CodeFieldToken } from "@reddb-io/design-system/data/CodeField";

const SQL_KEYWORDS = new Set(
  `select from where join left right inner outer on and or not in as order by group having limit offset
   desc asc distinct count sum avg min max case when then else end is null true false like between with
   union all explain create table if exists primary key default insert into values update set delete
   begin commit rollback cast alter drop index over partition rows preceding following row current
   document kv config vault put get graph node edge shortest_path algorithm vector dim metric search
   similar to mode exact timeseries metrics hypertable time_column chunk_interval queue work push lpush
   events hll sketch filter add`.split(/\s+/),
);

const SQL_TYPES = new Set(
  "int integer bigint float double decimal boolean text date timestamp money currency country2 country3 geopoint".split(" "),
);

export const sqlGrammar: CodeFieldGrammar = {
  tokenize(value) {
    const tokens: CodeFieldToken[] = [];
    const pattern = /--[^\r\n]*|\/\*[\s\S]*?(?:\*\/|$)|'(?:''|[^'])*(?:'|$)|"(?:""|[^"])*(?:"|$)|(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?|[\p{L}_][\p{L}\p{M}\p{N}_$]*|\s+|[\s\S]/gu;
    for (const match of value.matchAll(pattern)) {
      const text = match[0];
      const start = match.index;
      // A name after `.` is a field (`r.from`), never a keyword.
      const word = text.toLowerCase();
      let kind = "text";
      if (text.startsWith("--") || text.startsWith("/*")) kind = "comment";
      else if (text[0] === "'" || text[0] === '"') kind = "string";
      else if (/^(?:\d|\.\d)/.test(text)) kind = "number";
      else if (value[start - 1] !== ".") {
        if (SQL_KEYWORDS.has(word)) kind = "keyword";
        else if (SQL_TYPES.has(word)) kind = "type";
      }
      const previous = tokens.at(-1);
      if (kind === "text" && previous?.kind === "text") {
        previous.value += text;
        previous.end = start + text.length;
      } else {
        tokens.push({ kind, value: text, start, end: start + text.length });
      }
    }
    return tokens;
  },
};

export function highlightSql(source: string): string {
  return sqlGrammar.tokenize(source).map(({ kind, value }) => {
    const text = value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
    return kind === "text" ? text : `<span class="sql-${kind}">${text}</span>`;
  }).join("");
}
