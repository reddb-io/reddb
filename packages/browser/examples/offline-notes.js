// One account per local database. The server owns access control and provisions
// notes(id TEXT PRIMARY KEY, revision TEXT NOT NULL, body TEXT). A null body
// is an explicit tombstone. Every writer must replace the revision when editing.
export async function prepareNotes(local) {
  await local.query('CREATE TABLE IF NOT EXISTS note_drafts (id TEXT PRIMARY KEY, base_rev TEXT NOT NULL, revision TEXT NOT NULL, body TEXT)')
}

export async function readNote(local, id) {
  const { rows } = await local.query('SELECT id, base_rev, revision, body FROM note_drafts WHERE id = $1', id)
  return rows[0]
}

// The body and pending intent (revision != base_rev) change in one statement.
// Compare both tokens so a delayed network reply cannot undo a newer local edit.
async function replace(local, previous, base, revision, body) {
  if (body !== null && typeof body !== 'string') throw new TypeError('Choose text or an explicit deletion')
  const result = await local.query(
    'UPDATE note_drafts SET base_rev = $1, revision = $2, body = $3 WHERE id = $4 AND base_rev = $5 AND revision = $6',
    base, revision, body, previous.id, previous.base_rev, previous.revision,
  )
  if (result.affected !== 1) throw new Error('The local note changed. Reload it before retrying.')
}

export function editNote(local, note, body) {
  return replace(local, note, note.base_rev, crypto.randomUUID(), body)
}

export async function syncNote(local, remote, id) {
  const draft = await readNote(local, id)
  async function readRemote() {
    const { rows } = await remote.query('SELECT id, revision, body FROM notes WHERE id = $1', id)
    // A missing or inaccessible row is never a delete instruction.
    if (!rows.length) throw new Error('Remote note unavailable')
    return rows[0]
  }
  let server = await readRemote()
  if (!draft) {
    await local.query('INSERT INTO note_drafts (id, base_rev, revision, body) VALUES ($1, $2, $3, $4)',
      id, server.revision, server.revision, server.body)
    return { status: 'synced' }
  }
  if (draft.revision !== draft.base_rev) {
    if (server.revision === draft.base_rev) {
      await remote.query('UPDATE notes SET revision = $1, body = $2 WHERE id = $3 AND revision = $4',
        draft.revision, draft.body, id, draft.base_rev)
      server = await readRemote()
    }
    // A retry after a lost acknowledgement may already see this exact edit.
    if (server.revision !== draft.revision || server.body !== draft.body) {
      return { status: 'conflict', draft, server }
    }
  }
  if (draft.base_rev !== server.revision) {
    await replace(local, draft, server.revision, server.revision, server.body)
  }
  return { status: 'synced' }
}

// Resolve only the conflict the user saw. A subsequent sync compares against
// that server revision again before attempting to publish the merged text.
export function resolveNote(local, { draft, server }, body) {
  const revision = body === server.body ? server.revision : crypto.randomUUID()
  return replace(local, draft, server.revision, revision, body)
}
