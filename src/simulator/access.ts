import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto'
import type { IncomingMessage } from 'node:http'

const keyHash = process.env.SIM_ACCESS_KEY_SHA256
if (keyHash !== undefined && !/^[a-f0-9]{64}$/.test(keyHash)) {
  throw new Error('SIM_ACCESS_KEY_SHA256 must contain a SHA-256 hash in lowercase hex')
}
export const accessRequired = keyHash !== undefined
const sessionSecret = randomBytes(32)
const sessionSeconds = 12 * 60 * 60
const cookieName = 'buddee_sim_session'

function signature(session: string) {
  return createHmac('sha256', sessionSecret).update(session).digest()
}

export function acceptsKey(key: string) {
  return keyHash !== undefined &&
    timingSafeEqual(createHash('sha256').update(key).digest(), Buffer.from(keyHash, 'hex'))
}

export function sessionCookie() {
  const expires = Math.floor(Date.now() / 1000) + sessionSeconds
  const session = expires + '.' + randomBytes(16).toString('hex')
  return `${cookieName}=${session}.${signature(session).toString('hex')}; Max-Age=${sessionSeconds}; HttpOnly; Secure; SameSite=Strict`
}

export function hasSession(request: IncomingMessage) {
  const cookie = request.headers.cookie?.split(';').map(value => value.trim())
    .find(value => value.startsWith(cookieName + '='))
  const match = /^(\d{1,12}\.[a-f0-9]{32})\.([a-f0-9]{64})$/.exec(cookie?.slice(cookieName.length + 1) ?? '')
  if (!match) return false
  const [, session, digest] = match
  return Number(session.split('.')[0]) > Math.floor(Date.now() / 1000) &&
    timingSafeEqual(signature(session), Buffer.from(digest, 'hex'))
}
