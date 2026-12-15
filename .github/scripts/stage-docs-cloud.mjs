import { writeFileSync } from 'node:fs'

// This is a public Pages asset. Never echo configuration values into build logs.
function publicSettings(raw) {
  const config = JSON.parse(raw)
  const { issuer, clientId, scope, resource, credentialUrl, credentialBody, baseUrl, model } = config
  for (const value of [issuer, resource, credentialUrl, baseUrl]) {
    const url = new URL(value)
    if (url.protocol !== 'https:' || url.username || url.password || /[?#\s]/.test(value) ||
        !url.hostname.includes('.') || /(^|[.-])(staging|stg|local|localhost|internal|test)([.-]|$)/i.test(url.hostname) ||
        /^[\d.]+$/.test(url.hostname)) throw new Error()
  }
  if (![clientId, scope, model].every(v => typeof v === 'string' && v.trim()) ||
      !credentialBody || typeof credentialBody !== 'object' || Array.isArray(credentialBody) ||
      /"(?:[^"]*secret|password|api[_-]?key|(?:access[_-]?|refresh[_-]?)?token|authorization)"\s*:/i.test(JSON.stringify(config))) {
    throw new Error()
  }
  return { issuer, clientId, scope, resource, credentialUrl, credentialBody, baseUrl, model }
}

let settings
try {
  settings = publicSettings(process.env.REDDB_DOCS_CLOUD_PUBLIC_JSON)
} catch {
  throw new Error('Invalid public documentation sign-in settings')
}
writeFileSync('dist/docs/cloud.json', JSON.stringify(settings), { flag: 'wx' })
