/**
 * Consent Mode v2 state owner (deep module).
 *
 * Public API: getConsent, setConsent, onChange, pushToDataLayer,
 * bindConsentDefaults, bindConsentTransport, configureConsentDefaults. The package owns
 * the `__rdb_consent` cookie format, application defaults, and `gtag('consent', ...)`
 * payloads. No DOM dep beyond `document.cookie` and `window.dataLayer`.
 *
 * Same package consumed by apps/app-landing (banner + initial defaults) and
 * apps/app-clients (signed-in users — slice #8).
 */

const COOKIE_NAME = '__rdb_consent'
const COOKIE_MAX_AGE_S = 60 * 60 * 24 * 365 // 1 year

export type ConsentValue = 'granted' | 'denied'

export interface ConsentState {
  ad_storage: ConsentValue
  ad_user_data: ConsentValue
  ad_personalization: ConsentValue
  analytics_storage: ConsentValue
  functionality_storage: ConsentValue
  security_storage: ConsentValue
}

export interface ConsentSnapshot extends ConsentState {
  /** True until setConsent is called for the first time (no cookie yet). */
  is_default: boolean
}

type ConsentTransport = (command: 'default' | 'update', state: ConsentState & { wait_for_update?: number }) => void
let consentTransport: ConsentTransport | null = null

/** Use a native CMP/GTM transport instead of queued gtag consent commands. */
export function bindConsentTransport(transport: ConsentTransport): () => void {
  consentTransport = transport
  return () => { if (consentTransport === transport) consentTransport = null }
}

export const DEFAULT_CONSENT: ConsentState = {
  ad_storage: 'denied',
  ad_user_data: 'denied',
  ad_personalization: 'denied',
  analytics_storage: 'denied',
  functionality_storage: 'granted',
  security_storage: 'granted',
}

let configuredDefaults: ConsentState = { ...DEFAULT_CONSENT }

/** Configure this application's defaults before initializing measurement. Saved choices take precedence. */
export function configureConsentDefaults(state: ConsentState): void {
  configuredDefaults = { ...state }
}

/* eslint-disable @typescript-eslint/no-explicit-any */
type GtagArgs = [string, string, ...unknown[]]
interface ConsentEnv {
  getCookie: (name: string) => string | null
  setCookie: (name: string, value: string, maxAgeS: number) => void
  pushDataLayer: (entry: GtagArgs) => void
  callGtag: (...args: GtagArgs) => void
}

function browserEnv(): ConsentEnv {
  return {
    getCookie: (name) => {
      if (typeof document === 'undefined') return null
      const target = `${name}=`
      const found = document.cookie.split('; ').find((c) => c.startsWith(target))
      try { return found ? decodeURIComponent(found.slice(target.length)) : null }
      catch { return '' } // Present but malformed, distinct from a missing cookie.
    },
    setCookie: (name, value, maxAgeS) => {
      if (typeof document === 'undefined') return
      document.cookie = `${name}=${encodeURIComponent(value)}; max-age=${maxAgeS}; path=/; samesite=lax${document.location?.protocol === 'https:' ? '; secure' : ''}`
    },
    pushDataLayer: (entry) => {
      const w = globalThis as unknown as { dataLayer?: GtagArgs[] }
      w.dataLayer = w.dataLayer ?? []
      w.dataLayer.push(entry)
    },
    callGtag: (...args) => {
      const w = globalThis as unknown as { gtag?: (...args: GtagArgs) => void; dataLayer?: GtagArgs[] }
      if (typeof w.gtag === 'function') w.gtag(...args)
      else {
        w.dataLayer = w.dataLayer ?? []
        w.dataLayer.push(args)
      }
    },
  }
}

let env: ConsentEnv = browserEnv()

export function setEnvForTesting(custom: Partial<ConsentEnv> | null): void {
  env = custom ? { ...browserEnv(), ...custom } : browserEnv()
  // Reset listener state so test isolation holds.
  listeners.length = 0
  lastEmittedHash = ''
  consentTransport = null
  configuredDefaults = { ...DEFAULT_CONSENT }
}

const listeners: Array<(s: ConsentSnapshot) => void> = []
let lastEmittedHash = ''

function parseCookie(raw: string | null): Partial<ConsentState> | null {
  if (!raw) return null
  try {
    const parsed = JSON.parse(raw)
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return null
    const state: Partial<ConsentState> = {}
    for (const key of Object.keys(DEFAULT_CONSENT) as Array<keyof ConsentState>) {
      if (parsed[key] !== undefined) {
        if (parsed[key] !== 'granted' && parsed[key] !== 'denied') return null
        state[key] = parsed[key]
      }
    }
    return state
  } catch {
    return null
  }
}

function merge(base: ConsentState, patch: Partial<ConsentState>): ConsentState {
  return { ...base, ...patch }
}

function hash(s: ConsentState): string {
  return [
    s.ad_storage,
    s.ad_user_data,
    s.ad_personalization,
    s.analytics_storage,
    s.functionality_storage,
    s.security_storage,
  ].join('|')
}

export function getConsent(): ConsentSnapshot {
  const raw = env.getCookie(COOKIE_NAME)
  if (raw === null) return { ...configuredDefaults, is_default: true }
  const fromCookie = parseCookie(raw)
  if (!fromCookie) return { ...DEFAULT_CONSENT, is_default: true }
  return { ...merge(DEFAULT_CONSENT, fromCookie), is_default: false }
}

export function setConsent(patch: Partial<ConsentState>): ConsentSnapshot {
  const current = getConsent()
  const next = merge(current, patch)
  const merged: ConsentState = {
    ad_storage: next.ad_storage,
    ad_user_data: next.ad_user_data,
    ad_personalization: next.ad_personalization,
    analytics_storage: next.analytics_storage,
    functionality_storage: next.functionality_storage,
    security_storage: next.security_storage,
  }
  env.setCookie(COOKIE_NAME, JSON.stringify(merged), COOKIE_MAX_AGE_S)
  pushToDataLayer(merged)
  const snap: ConsentSnapshot = { ...merged, is_default: false }
  const h = hash(merged)
  if (h !== lastEmittedHash) {
    lastEmittedHash = h
    for (const cb of listeners) cb(snap)
  }
  return snap
}

export function onChange(cb: (s: ConsentSnapshot) => void): () => void {
  listeners.push(cb)
  return () => {
    const i = listeners.indexOf(cb)
    if (i >= 0) listeners.splice(i, 1)
  }
}

/** Send an update through the native transport or gtag. Called before onChange. */
export function pushToDataLayer(state: ConsentState): void {
  if (consentTransport) consentTransport('update', { ...state })
  else env.callGtag('consent', 'update', { ...state })
}

/** Set application defaults before measurement through the native transport or gtag. */
export function bindConsentDefaults(): void {
  const state = { ...configuredDefaults, wait_for_update: 500 }
  if (consentTransport) consentTransport('default', state)
  else env.callGtag('consent', 'default', state)
}
