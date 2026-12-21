import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import vm from 'node:vm';
import { designSystemAssets } from '../packages/docs-site/design-system-assets.mjs';
import { sqlGrammar } from '../packages/browser-example/src/sql-grammar.ts';

const site = new URL('../docs/site/', import.meta.url);

test('the SQL grammar preserves executable text including literal HTML', () => {
  const sql = "select r.from, 'O''Hare <T1> & Gate', 1.5e-2 -- WHERE\n/* LIMIT 5 */";
  const tokens = sqlGrammar.tokenize(sql);
  assert.equal(tokens.map(token => token.value).join(''), sql);
  assert.deepEqual(tokens.filter(token => token.kind !== 'text').map(({ kind, value }) => [kind, value]), [
    ['keyword', 'select'], ['string', "'O''Hare <T1> & Gate'"], ['number', '1.5e-2'],
    ['comment', '-- WHERE'], ['comment', '/* LIMIT 5 */'],
  ]);
});

test('the static documentation uses the pinned design system release', async () => {
  const vendor = new URL('../vendor/ds/', import.meta.url);
  const receipt = JSON.parse(await readFile(new URL('design-system.receipt.json', vendor), 'utf8'));
  for (const [file, source] of Object.entries(designSystemAssets)) {
    const bytes = await readFile(new URL(source, vendor));
    assert.equal(createHash('sha256').update(bytes).digest('hex'), receipt.files[source], file);
  }
});

test('the docs use the pinned rio-lair consent sources', async () => {
  const folder = new URL('../packages/browser-example/vendor/docs-ds/rio-consent/', import.meta.url);
  const receipt = JSON.parse(await readFile(new URL('receipt.json', folder), 'utf8'));
  for (const [name, digest] of Object.entries(receipt.files)) {
    assert.equal(createHash('sha256').update(await readFile(new URL(name, folder))).digest('hex'), digest, name);
  }
});

test('bookmarks from the Docsify site open the corresponding archived guide', async () => {
  const script = await readFile(new URL('legacy-links.js', site), 'utf8');
  const archive = 'https://github.com/reddb-io/reddb/blob/f1106b7a210585016b21074b297acd1ff86eea21/docs/legacy/';
  for (const [hash, expected] of [
    ['#/guides/geo-operations', archive + 'guides/geo-operations.md'],
    ['#/query/search-commands.md?id=ask', archive + 'query/search-commands.md#ask'],
    ['#/api/postgres-wire', './guide/postgresql/'],
    ['#/api/postgres-wire.md?id=authentication', './guide/postgresql/#tls'],
    ['#/api/postgres-wire?id=type-mapping', archive + 'api/postgres-wire.md#type-mapping'],
    ['#/release/v1.25.0', archive + 'release/v1.25.0.md'],
    ['#content', undefined], ['#/', undefined], ['#//other.example/path', undefined],
    ['#/../README', undefined],
  ]) {
    let destination;
    vm.runInNewContext(script, { URL, location: { hash, replace(url) { destination = url; } } });
    assert.equal(destination, expected, hash);
  }
});
