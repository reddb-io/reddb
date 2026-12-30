import assert from 'node:assert/strict'
import { readFile } from 'node:fs/promises'
import { test } from 'node:test'
import { functionGroups } from '../../packages/docs-site/functions.mjs'
import { typeNames } from '../../packages/docs-site/type-names.mjs'
const read = path => readFile(new URL('../../' + path, import.meta.url), 'utf8')
const strings = source => [...source.matchAll(/"([A-Z][A-Z0-9_ ]*)"/g)].map(([, name]) => name)
function body(source, signature) {
  const start = source.indexOf(signature)
  assert.ok(start >= 0, 'Not found: ' + signature)
  return source.slice(start, source.indexOf('\n}', start))
}
test('the docs name every column type that CREATE TABLE accepts', async () => {
  const source = await read('crates/reddb-types/src/types.rs')
  const start = source.indexOf('pub fn from_sql_type_name(')
  const accepted = strings(source.slice(start, source.indexOf('_ => return None', start)))
  assert.ok(accepted.length > 80, 'The list of type names moved. Update this test.')
  const documented = new Set(Object.values(typeNames).flat())
  for (const page of ['primitives', 'temporal', 'temperature', 'network', 'geo', 'locale', 'references', 'secrets']) {
    for (const [, name] of (await read(`docs/legacy/types/${page}.md`)).matchAll(/^## ([A-Z]\w*)\r?$/gm)) documented.add(name.toUpperCase())
  }
  assert.deepEqual(accepted.filter(name => !documented.has(name)), [],
    'Add a section under docs/legacy/types/, or another name in packages/docs-site/type-names.mjs')
  assert.deepEqual(Object.values(typeNames).flat().filter(name => !accepted.includes(name)), [], 'The parser no longer accepts these names')
})
test('the docs list every SQL function', async () => {
  const catalog = await read('crates/reddb-types/src/function_catalog.rs')
  const parser = await read('crates/reddb-rql/src/parser/table.rs')
  const table = catalog.slice(catalog.indexOf('FUNCTION_CATALOG'))
  const names = new Set([
    ...[...table.matchAll(/^\s*(?:scalar|variadic|aggregate|volatile)\w*\(\s*"([A-Z0-9_]+)"/gm)].map(([, name]) => name),
    ...strings(body(parser, 'fn is_scalar_function(')),
    ...strings(body(parser, 'fn is_aggregate_function(')),
  ])
  assert.ok(names.size > 110, 'The function catalog moved. Update this test.')
  const documented = new Set(functionGroups.flatMap(group => group.functions)
    .flatMap(([call, , , others = []]) => [...call.replace(/'[^']*'/g, '').match(/[A-Z][A-Z0-9_]+/g), ...others]))
  assert.deepEqual([...names].filter(name => !documented.has(name)), [], 'Add these functions to packages/docs-site/functions.mjs')
})
