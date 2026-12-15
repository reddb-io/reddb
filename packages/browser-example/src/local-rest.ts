import { get, writable } from 'svelte/store'
import type { openEmbedded } from '@reddb-io/browser'

export type LocalDB = Awaited<ReturnType<typeof openEmbedded>>
type Reply = { status: number; headers: Record<string, string>; body: string }
type Publication = { db: LocalDB; table: string; fields: string[] }

// Per document, deliberately not stored in OPFS, the service worker or another tab.
export const publication = writable<Publication | undefined>()
export function stopRest() { publication.set(undefined) }

export function listenRest() {
  const handle = async (event: MessageEvent) => {
    if (event.source !== navigator.serviceWorker.controller || event.data?.type !== 'rest-request') return
    const port = event.ports[0]
    if (!port) return
    try {
      const { method, path, body, prefer } = event.data
      const active = get(publication)
      if (!active) {
        port.postMessage({ status: 404, body: '{"error":"Resource unavailable"}' })
        return
      }
      const { db, table, fields } = active
      const resources = { [table]: {
        fields, key: fields[0], insert: fields, update: fields.slice(1), delete: true,
      } }
      port.postMessage(await db.invoke('rest.request', { resources, method, path, body, prefer }) as Reply)
    } catch {
      port.postMessage({ status: 503, body: '{"error":"Local database unavailable"}' })
    } finally { port.close() }
  }
  navigator.serviceWorker?.addEventListener('message', handle)
  return () => {
    stopRest()
    navigator.serviceWorker?.removeEventListener('message', handle)
  }
}

// An older cached worker could forward the request to the network. Require an
// acknowledgement from this exact controller before sending any local data.
async function controller() {
  const worker = navigator.serviceWorker?.controller
  if (!worker) throw new Error('The local service worker is not ready.')
  const { port1, port2 } = new MessageChannel()
  try {
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('Reload to activate the local REST worker.')), 3000)
      port1.onmessage = () => { clearTimeout(timer); resolve() }
      worker.postMessage({ type: 'rest-ready' }, [port2])
    })
  } finally { port1.close() }
  if (worker !== navigator.serviceWorker.controller) throw new Error('Local worker changed. Try again.')
}

export async function publish(db: LocalDB, table: string, fields: string[]) {
  await controller()
  publication.set({ db, table, fields })
  try {
    const response = await fetch('/rest/v1/' + table)
    if (!response.ok) throw new Error(response.status + ' ' + await response.text())
    return response
  } catch (error) { stopRest(); throw error }
}

export async function send(method: string, path: string, body: string) {
  if (!get(publication)) throw new Error('Publish a table first.')
  const url = new URL(path, location.origin)
  if (!path.startsWith('/rest/v1/') || url.origin !== location.origin ||
      !url.pathname.startsWith('/rest/v1/') || url.hash) throw new Error('Use a local /rest/v1/ path.')
  await controller()
  return fetch(url, { method, headers: { 'Content-Type': 'application/json' }, body: body || undefined })
}
