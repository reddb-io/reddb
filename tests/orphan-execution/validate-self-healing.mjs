import { connectRedwire } from '../../drivers/js-client/src/redwire.js'

const host = process.argv[2] ?? '127.0.0.1'
const wirePort = Number(process.argv[3] ?? 15050)
const httpPort = Number(process.argv[4] ?? 15000)
const httpBase = `http://${host}:${httpPort}`

const sleep = ms => new Promise(r => setTimeout(r, ms))

async function readyState() {
  const res = await fetch(`${httpBase}/health/ready`, { signal: AbortSignal.timeout(5000) })
  const body = await res.json().catch(() => ({}))
  return { status: res.status, ready: body.status, reason: body.reason }
}

const before = await readyState()
console.log(`antes:      HTTP ${before.status} status=${before.ready}`)
if (before.status !== 200) {
  console.log('FALHA: esperava 200 no baseline saudável')
  process.exit(1)
}

const clients = []
for (let i = 0; i < 8; i++) {
  try {
    const c = await connectRedwire({ host, port: wirePort, clientName: `sh${i}` })
    clients.push(c)
  } catch { /* fila cheia é aceitável */ }
}
console.log(`sessões abertas: ${clients.length}`)

for (const c of clients) {
  for (let k = 0; k < 4; k++) {
    const payload = 'x'.repeat(64 * 1024)
    c.call('query', { sql: `KV PUT 'sh:wedge:${k}' = '${payload}'` }).catch(() => {})
  }
}
for (const c of clients) { try { c.socket.destroy() } catch {} }
console.log('sessões destruídas no meio das execuções; aguardando deadline…')

const deadlineAt = Date.now() + 60_000
let degraded = false
while (Date.now() < deadlineAt) {
  await sleep(3000)
  const now = await readyState().catch(() => ({ status: 'ERR', ready: '?' }))
  console.log(`  probe: HTTP ${now.status} status=${now.ready} reason=${now.reason ?? '-'}`)
  if (now.status === 503) { degraded = true; break }
}

console.log('--- resultado ---')
if (degraded) {
  console.log('✅ SELF-HEALING VALIDADO: wedge degrada /health/ready para 503 (o K8s reiniciaria o pod).')
  process.exit(0)
}
console.log('❌ NÃO DEGRADOU: o wedge continua invisível ao readiness.')
process.exit(2)
