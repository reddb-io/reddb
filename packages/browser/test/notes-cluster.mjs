// A disposable, loopback-only fixture mirroring e2e_cli_sharded_cluster.rs.
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { setTimeout as wait } from 'node:timers/promises'
import { connect } from '../../../drivers/js-client/src/index.browser.js'

async function endpoints() {
  const reservations = []
  try {
    for (let i = 0; i < 6; i++) {
      const socket = createServer()
      socket.listen(0, '127.0.0.1')
      await once(socket, 'listening')
      reservations.push(socket)
    }
    return reservations.map(socket => '127.0.0.1:' + socket.address().port)
  } finally {
    await Promise.all(reservations.map(socket => new Promise(done => socket.close(done))))
  }
}

export async function startCluster(t, binary) {
  const ports = await endpoints()
  const hosts = ports.slice(0, 3)
  const peers = hosts.map((host, i) =>
    `node-${i + 1}=grpc=http://${ports[i + 3]};http=http://${host}`).join(',')
  const cwd = await mkdtemp(join(tmpdir(), 'reddb-notes-'))
  const nodes = []
  const clients = []
  t.after(async () => {
    await Promise.allSettled(clients.map(client => client.close()))
    for (const { child } of nodes) child.kill()
    await Promise.all(nodes.map(node => node.stopped))
    await rm(cwd, { recursive: true, force: true, maxRetries: 3 })
  })
  for (const [i, host] of hosts.entries()) {
    const child = spawn(resolve(binary), ['server', '--role', 'cluster-member', '--dev',
      '--grpc-bind', ports[i + 3], '--http-bind', host, '--path', join(cwd, `node-${i}.rdb`),
      '--workers', '2', '--no-log-file'], {
      cwd, windowsHide: true, stdio: ['ignore', 'ignore', 'inherit'],
      env: {
        ...process.env, REDDB_TOPOLOGY: 'cluster', REDDB_NODE_ID: `node-${i + 1}`,
        REDDB_CLUSTER_ID: 'offline-notes', REDDB_CLUSTER_PEERS: peers,
        REDDB_CLUSTER_REPLICATION_FACTOR: '3', REDDB_CLUSTER_RANGES_PER_COLLECTION: '6',
        REDDB_CLUSTER_COMMIT_POLICY: 'quorum',
      },
    })
    await once(child, 'spawn')
    nodes.push({ child, stopped: once(child, 'exit') })
  }
  const urls = hosts.map(host => 'http://' + host)
  for (let attempt = 0; attempt < 120; attempt++) {
    if (nodes.some(({ child }) => child.exitCode !== null)) throw new Error('Cluster member exited')
    const ready = await Promise.all(urls.map(async url => {
      const response = await fetch(url + '/cluster/topology', { signal: AbortSignal.timeout(1000) }).catch(() => null)
      await response?.body?.cancel()
      return response?.ok
    }))
    if (ready.every(Boolean)) {
      for (const url of urls) clients.push(await connect(url))
      return clients
    }
    await wait(250)
  }
  throw new Error('Timed out waiting for three cluster members')
}
