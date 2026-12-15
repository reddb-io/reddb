import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { once } from 'node:events'
import { createServer } from 'node:http'

export async function verifyCloudLogin(browser, root) {
  const page = await browser.newPage()
  const account = 'mock-account-grant'
  const token = 'mock-inference-credential'
  const messages = [], calls = [], logs = []
  let challenge, state, callback, rejected = false
  const reader = root + 'reference/'
  const sql = 'SELECT COUNT(*) AS n FROM stations'
  const api = createServer(async (req, res) => {
    res.setHeader('Access-Control-Allow-Origin', new URL(root).origin)
    res.setHeader('Access-Control-Allow-Headers', 'authorization, content-type')
    res.setHeader('Access-Control-Allow-Methods', 'POST, GET')
    if (req.method === 'OPTIONS') return res.writeHead(204).end()
    let body = ''
    for await (const chunk of req) body += chunk
    const url = new URL(req.url, issuer)
    const json = value => res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(value))
    if (url.pathname === '/.well-known/openid-configuration') {
      return json({ issuer: issuer + '/', authorization_endpoint: issuer + '/authorize/', token_endpoint: issuer + '/token/' })
    }
    if (url.pathname === '/authorize/') {
      const p = url.searchParams
      callback = new URL(p.get('redirect_uri'))
      state = p.get('state')
      challenge = p.get('code_challenge')
      calls.push([p.get('client_id'), p.get('response_type'), p.get('code_challenge_method'), callback.href,
        p.get('scope'), p.get('resource'), Boolean(p.get('nonce'))])
      callback.search = new URLSearchParams({ code: 'one-use-code', state: rejected ? 'wrong-state' : state, iss: issuer + '/' })
      return res.writeHead(302, { Location: callback.href }).end()
    }
    if (url.pathname === '/token/') {
      const p = new URLSearchParams(body)
      calls.push([p.get('grant_type'), p.get('redirect_uri'), p.get('code'), p.get('resource'), p.has('client_secret'),
        createHash('sha256').update(p.get('code_verifier')).digest('base64url') === challenge])
      return json({ access_token: account, token_type: 'Bearer' })
    }
    if (url.pathname === '/credential') {
      const { expiresAt, ...payload } = JSON.parse(body)
      const ttl = Date.parse(expiresAt) - Date.now()
      calls.push([req.method, req.headers.authorization, payload, ttl > 3500000 && ttl <= 3600000])
      return json({ data: { key: token } })
    }
    if (url.pathname !== '/v1/chat/completions') return res.writeHead(404).end()
    const chat = JSON.parse(body)
    messages.push({ ...chat, auth: req.headers.authorization })
    const message = { role: 'assistant' }
    if (messages.length === 1) {
      message.tool_calls = [{ id: 'first', type: 'function', function: { name: 'reddb_catalog', arguments: '{}' } }]
    } else if (messages.length === 2) {
      message.tool_calls = [{ id: 'second', type: 'function', function: {
        name: 'reddb_final_query', arguments: JSON.stringify({ sql, params: [], purpose: 'Count stations' }),
      } }]
    } else message.content = 'There are four stations [^1]'
    return json({ id: 'demo', model: 'example', object: 'chat.completion',
      choices: [{ index: 0, message, finish_reason: message.tool_calls ? 'tool_calls' : 'stop' }],
      usage: { prompt_tokens: 2, completion_tokens: 2, total_tokens: 4 } })
  })
  api.listen(0, '127.0.0.1')
  await once(api, 'listening')
  const issuer = 'http://127.0.0.1:' + api.address().port
  try {
    page.on('console', msg => logs.push(msg.text()))
    await page.route(root + 'cloud.json', route => route.fulfill({ json: {
      issuer: issuer + '/', clientId: 'docs', scope: 'inference', baseUrl: issuer + '/v1/', model: 'example',
      resource: issuer + '/api', credentialUrl: issuer + '/credential', credentialBody: { example: true },
    } }))
    await page.goto(reader)
    await page.getByRole('button', { name: /Developer Console/ }).click()
    const login = page.getByRole('button', { name: 'Sign in to RedDB Cloud' })
    rejected = true
    await login.click()
    await page.getByText(/Sign-in did not complete/).waitFor({ timeout: 120000 })
    assert.equal(calls.length, 1)
    assert.equal(page.url(), reader)
    rejected = false
    await login.click()
    const question = page.getByRole('textbox', { name: 'Ask RedDB' })
    await question.waitFor({ timeout: 120000 })
    assert.equal(page.url(), reader)
    assert.deepEqual(calls.slice(1), [
      ['docs', 'code', 'S256', reader, 'inference', issuer + '/api', true],
      ['authorization_code', reader, 'one-use-code', issuer + '/api', false, true],
      ['POST', 'Bearer ' + account, { name: 'RedDB Docs', example: true }, true],
    ])
    assert.equal(messages.length, 0)
    await question.fill("How many stations? '")
    await page.getByRole('button', { name: 'Ask RedDB', exact: true }).click()
    await page.getByText(/There are four stations/).waitFor()
    assert.equal(messages.length, 3)
    assert.ok(messages.every(m => m.auth === 'Bearer ' + token && m.model === 'example'))
    assert.ok(messages[0].tools.some(t => t.function.name === 'reddb_final_query'))
    assert.ok(messages[1].messages.some(m => m.role === 'tool' && m.tool_call_id === 'first'))
    await page.getByText('Execution and sources').click()
    assert.match(await page.locator('.cloud-ask pre').innerText(), /"n": 4/)
    const stored = await page.evaluate(async () => {
      const e = await import('../browser/docs-engine.js')
      const backup = new TextDecoder().decode(await e.backup())
      return [JSON.stringify([sessionStorage, localStorage]), backup.includes('mock-inference-credential'),
        backup.includes('mock-account-grant')]
    })
    assert.deepEqual(stored.slice(1), [false, false])
    assert.doesNotMatch([stored[0], ...logs].join(' '), /mock-account-grant|mock-inference-credential|one-use-code/)
    await page.getByRole('button', { name: 'Disconnect AI' }).click()
    await login.waitFor()
    assert.equal(await page.evaluate(async () => {
      const e = await import('../browser/docs-engine.js')
      return (await e.query('SELECT COUNT(*) FROM stations')).rows[0][0]
    }), 4)
    await page.goto(callback.href)
    await page.getByText(/Sign-in did not complete/).waitFor()
    assert.equal(calls.length, 4, 'a consumed OAuth callback must not be exchanged again')
    assert.equal(messages.length, 3)
  } finally {
    await page.close()
    api.closeAllConnections()
    api.close()
  }
}
