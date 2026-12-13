// The server connection is supplied only when reconciling. The local draft
// (including its pending intent) is a single row in the application's .rdb.
export function syncTable(local, { table, drafts }) {
  for (const name of [table, drafts]) {
    if (typeof name !== 'string' || !/^[a-z][a-z0-9_]{0,62}$/.test(name)) {
      throw new TypeError('Expected a simple lowercase table name')
    }
  }

  async function prepare() {
    await local.query(`CREATE TABLE IF NOT EXISTS ${drafts} (id TEXT PRIMARY KEY, base_rev TEXT NOT NULL, revision TEXT NOT NULL, body TEXT)`)
  }

  async function read(id) {
    const { rows } = await local.query(`SELECT id, base_rev, revision, body FROM ${drafts} WHERE id = $1`, id)
    return rows[0]
  }

  async function pending(after = '') {
    const { rows } = await local.query(
      `SELECT id FROM ${drafts} WHERE revision <> base_rev AND id > $1 ORDER BY id LIMIT 100`, after,
    )
    return rows.map(row => row.id)
  }

  async function replace(previous, base, revision, body) {
    if (body !== null && typeof body !== 'string') throw new TypeError('Choose text or an explicit deletion')
    const result = await local.query(
      `UPDATE ${drafts} SET base_rev = $1, revision = $2, body = $3 WHERE id = $4 AND base_rev = $5 AND revision = $6`,
      base, revision, body, previous.id, previous.base_rev, previous.revision,
    )
    if (result.affected !== 1) throw new Error('The local row changed. Reload before retrying.')
  }

  function edit(draft, body) {
    return replace(draft, draft.base_rev, crypto.randomUUID(), body)
  }

  function resolve({ draft, server }, body) {
    if (draft.id !== server.id) throw new TypeError('Expected a conflict for the same row')
    const revision = body === server.body ? server.revision : crypto.randomUUID()
    return replace(draft, server.revision, revision, body)
  }

  async function sync(remote, id) {
    const draft = await read(id)
    async function reconcile() {
      // Read the revision and value in one snapshot. Only a changed revision
      // transfers a body. An absent row may be hidden by a server policy.
      const { rows } = await remote.query(
        `SELECT id, revision, CASE WHEN revision = $1 THEN NULL ELSE body END AS body FROM ${table} WHERE id = $2`,
        draft?.base_rev ?? null, id,
      )
      if (rows.length !== 1) throw new Error('Remote row unavailable')
      const server = rows[0]
      const status = await local.client.call('sync.row.v1', { drafts, id, draft: draft ?? null, server })
      if (status === 'conflict') return { status, draft, server }
      return { status }
    }
    const result = await reconcile()
    if (result.status !== 'upload') return result
    await remote.query(`UPDATE ${table} SET revision = $1, body = $2 WHERE id = $3 AND revision = $4`,
      draft.revision, draft.body, id, draft.base_rev)
    const confirmed = await reconcile()
    if (confirmed.status === 'upload') throw new Error('Remote write was not confirmed')
    return confirmed
  }

  return { prepare, read, pending, edit, sync, resolve }
}
