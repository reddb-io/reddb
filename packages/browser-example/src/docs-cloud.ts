// The deployment supplies public OAuth metadata at runtime. No environment
// addresses or service credentials belong in the static site.
declare const __DOCS_CLOUD__: boolean
export const cloudEnabled = __DOCS_CLOUD__
const pending = 'reddb-docs-oauth'
const root = new URL(document.body.dataset.root ?? './', location.href)
const callback = new URL('reference/', root)
const params = new URLSearchParams(location.search)
export const returning = cloudEnabled && location.pathname === callback.pathname &&
  (params.has('code') || params.has('error')) && params.has('state')
if (returning) history.replaceState(null, '', callback.pathname)

function endpoint(value: unknown): string {
  if (typeof value !== 'string') throw new Error()
  const url = new URL(value)
  const local = url.protocol === 'http:' && ['localhost', '127.0.0.1'].includes(url.hostname)
  if ((!local && url.protocol !== 'https:') || url.username || url.password || /[?#\s]/.test(value)) throw new Error()
  return value
}

async function request(url: string, init?: RequestInit) {
  const response = await fetch(url, {
    ...init, signal: AbortSignal.timeout(15000), cache: 'no-store', credentials: 'omit',
    redirect: 'error', referrerPolicy: 'no-referrer',
  })
  if (!response.ok) throw new Error()
  return response.json()
}

function encode(bytes: Uint8Array) {
  return btoa(String.fromCharCode(...bytes)).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '')
}

async function settings() {
  const raw = await request(new URL('cloud.json', root).href)
  const { clientId, scope, model, credentialBody } = raw
  if (![clientId, scope, model].every(v => typeof v === 'string' && v.trim())) throw new Error()
  if (!credentialBody || typeof credentialBody !== 'object' || Array.isArray(credentialBody)) throw new Error()
  const issuer = endpoint(raw.issuer)
  const config = { issuer, clientId, scope, model, resource: endpoint(raw.resource),
    credentialUrl: endpoint(raw.credentialUrl), credentialBody,
    baseUrl: endpoint(raw.baseUrl).replace(/\/$/, '') }
  const metadata = await request(issuer.replace(/\/$/, '') + '/.well-known/openid-configuration')
  if (metadata.issuer !== issuer) throw new Error()
  const authorize = endpoint(metadata.authorization_endpoint)
  const token = endpoint(metadata.token_endpoint)
  if ([authorize, token].some(url => new URL(url).origin !== new URL(issuer).origin)) throw new Error()
  return { ...config, authorize, token }
}

export async function signIn(database: string, release: () => Promise<void>) {
  const config = await settings()
  const state = encode(crypto.getRandomValues(new Uint8Array(32)))
  const verifier = encode(crypto.getRandomValues(new Uint8Array(32)))
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(verifier))
  sessionStorage.setItem(pending, JSON.stringify({ state, verifier, database, config, expires: Date.now() + 600000 }))
  const url = new URL(config.authorize)
  url.search = new URLSearchParams({
    client_id: config.clientId, response_type: 'code', redirect_uri: callback.href, scope: config.scope,
    state, resource: config.resource, nonce: encode(crypto.getRandomValues(new Uint8Array(32))),
    code_challenge: encode(new Uint8Array(hash)), code_challenge_method: 'S256',
  }).toString()
  await release()
  location.assign(url)
}

export async function finishSignIn(database: string, report: (message: string) => void) {
  const stored = sessionStorage.getItem(pending)
  sessionStorage.removeItem(pending)
  const login = stored && JSON.parse(stored)
  const code = params.get('code')
  if (!returning || !login || !code || params.has('error') || params.getAll('code').length !== 1 ||
      params.getAll('state').length !== 1 || params.get('state') !== login.state ||
      database !== login.database || Date.now() >= login.expires) throw new Error()
  const config = await settings()
  if (JSON.stringify(config) !== JSON.stringify(login.config) ||
      (params.has('iss') && (params.getAll('iss').length !== 1 || params.get('iss') !== config.issuer))) throw new Error()
  report('Completing sign-in…')
  const grant = await request(config.token, {
    method: 'POST', body: new URLSearchParams({
      grant_type: 'authorization_code', client_id: config.clientId, code_verifier: login.verifier,
      redirect_uri: callback.href, resource: config.resource, code,
    }),
  })
  if (typeof grant.access_token !== 'string' || !grant.access_token ||
      grant.token_type?.toLowerCase() !== 'bearer') throw new Error()
  report('Requesting temporary AI access…')
  const expiresAt = Date.now() + 3600000
  const result = await request(config.credentialUrl, {
    method: 'POST', headers: { Authorization: 'Bearer ' + grant.access_token, 'Content-Type': 'application/json' },
    body: JSON.stringify({ ...config.credentialBody, name: 'RedDB Docs', expiresAt: new Date(expiresAt).toISOString() }),
  })
  const token = result.data?.key
  if (typeof token !== 'string' || !/^\S+$/.test(token) || token === grant.access_token) throw new Error()
  return { token, expiresAt, baseUrl: config.baseUrl, model: config.model as string }
}
