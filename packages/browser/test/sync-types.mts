// Compile against both public client types without Node globals.
import { connect } from '@reddb-io/browser'
import { syncTable } from '@reddb-io/browser/sync'
import type { RedDB } from '../../../drivers/js-client/index.browser.js'

declare const remote: RedDB
const db = await connect('file:///offline.rdb')
const notes = syncTable(db, { table: 'notes', drafts: 'note_drafts' })
await notes.prepare()
for (const id of await notes.pending()) {
  const result = await notes.sync(remote, id)
  if (result.status === 'conflict') await notes.resolve(result, result.server.body)
}
await db.close()
