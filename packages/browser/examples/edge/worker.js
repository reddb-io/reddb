import { connectMemory } from '@reddb-io/browser/portable'
import engine from '@reddb-io/browser/engine.wasm'

// Only compiled code is shared between requests.
const worker = {
  async fetch(request) {
    const seats = Number(new URL(request.url).searchParams.get('seats'))
    if (!Number.isSafeInteger(seats) || seats < 1 || seats > 100) {
      return new Response('Expected 1 to 100 seats', { status: 400 })
    }
    const db = await connectMemory({ module: engine })
    try {
      await db.query('CREATE TABLE fares (route TEXT, cents INTEGER)')
      await db.query('INSERT INTO fares (route, cents) VALUES ($1, $2)', 'LIS-FCO', 4900)
      const result = await db.query('SELECT route, cents * $1 AS total FROM fares', seats)
      return Response.json(result.rows[0])
    } finally { await db.close() }
  },
}

export default worker

export const quote = {
  async test() {
    const response = await worker.fetch(new Request('https://example.test/?seats=2'))
    const { route, total } = await response.json()
    if (route !== 'LIS-FCO' || total !== 9800) throw new Error('Unexpected WASM query result')
  },
}
