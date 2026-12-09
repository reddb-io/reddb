import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import vm from 'node:vm';
import { highlightSql, sqlGrammar } from '../packages/browser-example/src/sql-grammar.ts';

const site = new URL('../docs/site/', import.meta.url);

test('SQL highlighting preserves executable text and escapes literal HTML', () => {
  const sql = "select r.from, 'O''Hare <T1> & Gate', 1.5e-2 -- WHERE\n/* LIMIT 5 */";
  const tokens = sqlGrammar.tokenize(sql);
  assert.equal(tokens.map(token => token.value).join(''), sql);
  assert.deepEqual(tokens.filter(token => token.kind !== 'text').map(({ kind, value }) => [kind, value]), [
    ['keyword', 'select'], ['string', "'O''Hare <T1> & Gate'"], ['number', '1.5e-2'],
    ['comment', '-- WHERE'], ['comment', '/* LIMIT 5 */'],
  ]);
  assert.ok(highlightSql(sql).includes("O''Hare &lt;T1&gt; &amp; Gate"));
});

test('the static documentation uses the pinned design system release', async () => {
  const vendor = new URL('vendor/design-system/', site);
  const receipt = JSON.parse(await readFile(new URL('receipt.json', vendor), 'utf8'));
  for (const [file, entry] of Object.entries(receipt.files)) {
    const bytes = await readFile(new URL(file, vendor));
    assert.equal(createHash('sha256').update(bytes).digest('hex'), entry.sha256, file);
  }
});

test('docs analytics loads once on production and sends signup intent only while allowed', async () => {
  const script = await readFile(new URL('analytics.js', site), 'utf8');
  function open({ hostname = 'docs.reddb.io', cookie = '', globalPrivacyControl = false } = {}) {
    const scripts = [], signup = Object.assign(new EventTarget(), { dataset: { signup: 'navbar' } });
    const window = new EventTarget();
    const document = { cookie, head: { append: el => scripts.push(el.src) }, createElement: () => ({}),
      querySelectorAll: () => [signup] };
    vm.runInNewContext(script, { Event, window, document, location: { hostname, reload() {} }, navigator: { onLine: true, globalPrivacyControl } });
    return { window, scripts, signup, document };
  }
  assert.equal(open({ hostname: 'localhost' }).scripts.length, 0);
  assert.equal(open({ cookie: '__rdb_consent=broken' }).window.docsConsent.decided, false);
  const { window, scripts, signup, document } = open();
  const clicks = () => window.dataLayer.filter(entry => entry[0] === 'event' && entry[1] === 'docs_signup_click');
  signup.dispatchEvent(new Event('click'));
  assert.deepEqual(scripts, []);
  assert.equal(clicks().length, 0);
  window.docsConsent.choose(true);
  assert.equal(open({ cookie: document.cookie }).scripts.length, 1);
  window.docsConsent.choose(true);
  assert.deepEqual(scripts, ['https://www.googletagmanager.com/gtm.js?id=GTM-KZGJ67RF']);
  signup.dispatchEvent(new Event('click'));
  assert.equal(clicks()[0][2].placement, 'navbar');
  window.docsConsent.choose(false);
  signup.dispatchEvent(new Event('click'));
  assert.equal(clicks().length, 1);
  assert.equal(open({ cookie: document.cookie }).scripts.length, 0);
  const privateBrowser = open({ globalPrivacyControl: true });
  privateBrowser.window.docsConsent.choose(true);
  assert.deepEqual(privateBrowser.scripts, []);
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
