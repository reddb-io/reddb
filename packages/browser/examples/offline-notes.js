import { syncTable } from '../src/sync.js'

export function notes(local) {
  return syncTable(local, { table: 'notes', drafts: 'note_drafts' })
}

export const prepareNotes = local => notes(local).prepare()
export const readNote = (local, id) => notes(local).read(id)
export const editNote = (local, note, body) => notes(local).edit(note, body)
export const syncNote = (local, remote, id) => notes(local).sync(remote, id)
export const resolveNote = (local, conflict, body) => notes(local).resolve(conflict, body)
