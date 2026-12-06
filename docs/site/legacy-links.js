// Docsify stored the page and optional heading in the URL fragment.
const route = location.hash.match(/^#\/([^?#]+)(?:(?:\?id=|#)([^?#]*))?$/);
if (route) {
  const segments = route[1].replace(/\.md$/, '').split('/');
  const postgresHeadings = new Map([
    ['', ''], ['connecting-from-psql', '#psql'], ['authentication', '#tls'], ['go-pgx', '#pgx'],
  ]);
  if (segments.join('/') === 'api/postgres-wire' && postgresHeadings.has(route[2] || '')) {
    location.replace('./getting-started/postgresql/' + postgresHeadings.get(route[2] || ''));
  } else if (segments.every(segment => /^[\w-]+(?:\.[\w-]+)*$/.test(segment))) {
    const archive = new URL('https://github.com/reddb-io/reddb/blob/f1106b7a210585016b21074b297acd1ff86eea21/docs/legacy/');
    archive.pathname += segments.join('/') + '.md';
    archive.hash = route[2] || '';
    location.replace(archive.href);
  }
}
