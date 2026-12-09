import { openEmbedded } from '@reddb-io/browser'
import RedDBWorker from '@reddb-io/browser/worker?worker'

export async function openPrivateLab(initialSql: string[] = []) {
  const worker = new RedDBWorker()
  try { return await openEmbedded({ worker, initialSql }) }
  catch (error) { worker.terminate(); throw error }
}
