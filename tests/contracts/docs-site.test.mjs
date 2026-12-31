import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import vm from 'node:vm';
import { designSystemAssets } from '../../packages/docs-site/design-system-assets.mjs';
const site = new URL('../../docs/site/', import.meta.url);
test('the static documentation uses the pinned design system release', async () => {
  const vendor = new URL('../../vendor/ds/', import.meta.url);
  const receipt = JSON.parse(await readFile(new URL('design-system.receipt.json', vendor), 'utf8'));
  for (const [file, source] of Object.entries(designSystemAssets)) {
    const bytes = await readFile(new URL(source, vendor));
    assert.equal(createHash('sha256').update(bytes).digest('hex'), receipt.files[source], file);
  }
});
test('install commands name no package that is not published yet', async () => {
  const root = new URL('../../', import.meta.url);
  const files = execFileSync('git', ['ls-files', '-z', '*.md', 'docs/pages/*.html'], { cwd: root, encoding: 'utf8' });
  const unpublished = [
    /\bpip3? install\s+(-\S+\s+)*["']?reddb\b/,
    /\bcomposer require\s+["']?reddb-io\/reddb(?!:@dev)/,
    /\bdart pub add reddb(?!.*--path)/,
    /\bdotnet add package Reddb\b/,
    /\bgo get\s+(-\S+\s+)*github\.com\/reddb-io\/reddb-go@/,
    /\bdev\.reddb:reddb-(jvm|kotlin):/,
    /(pypi\.org\/project|pub\.dev\/packages)\/reddb/,
    /packagist\.org\/packages\/reddb-io\//,
  ];
  for (const file of files.split('\0').filter((name) => name && !name.startsWith('issues/'))) {
    const lines = (await readFile(new URL(file, root), 'utf8')).split('\n');
    lines.forEach((line, index) => {
      for (const pattern of unpublished) assert.doesNotMatch(line, pattern, `${file}:${index + 1}`);
    });
  }
});
test('the docs use the pinned rio-lair consent sources', async () => {
  const folder = new URL('../../packages/browser-example/vendor/docs-ds/rio-consent/', import.meta.url);
  const receipt = JSON.parse(await readFile(new URL('receipt.json', folder), 'utf8'));
  for (const [name, digest] of Object.entries(receipt.files)) {
    assert.equal(createHash('sha256').update(await readFile(new URL(name, folder))).digest('hex'), digest, name);
  }
});
test('bookmarks from the Docsify site open the corresponding archived guide', async () => {
  const script = await readFile(new URL('legacy-links.js', site), 'utf8');
  const archive = 'https://github.com/reddb-io/reddb/blob/f1106b7a210585016b21074b297acd1ff86eea21/docs/legacy/';
  for (const [hash, expected] of [
    ['#/getting-started/quickstarts', archive + 'getting-started/quickstarts.md'],
    ['#/guides/spatial-search', archive + 'guides/spatial-search.md'],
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
