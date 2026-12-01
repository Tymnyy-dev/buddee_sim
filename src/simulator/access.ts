import {
  createHash,
  createHmac,
  randomBytes,
  timingSafeEqual,
} from 'node:crypto';
import type {IncomingMessage} from 'node:http';

const KEY_HASH = process.env.SIM_ACCESS_KEY_SHA256;
if (KEY_HASH !== undefined && !/^[a-f0-9]{64}$/.test(KEY_HASH)) {
  throw new Error(
    'SIM_ACCESS_KEY_SHA256 must contain a SHA-256 hash in lowercase hex',
  );
}
/** Whether HTTP requests require an authenticated session. */
export const ACCESS_REQUIRED = KEY_HASH !== undefined;
const sessionSecret = randomBytes(32);
const SESSION_SECONDS = 12 * 60 * 60;
const COOKIE_NAME = 'buddee_sim_session';

function signature(session: string) {
  return createHmac('sha256', sessionSecret).update(session).digest();
}

/** Checks an access key against the configured hash. */
export function acceptsKey(key: string) {
  return (
    KEY_HASH !== undefined &&
    timingSafeEqual(
      createHash('sha256').update(key).digest(),
      Buffer.from(KEY_HASH, 'hex'),
    )
  );
}

/** Creates a signed session cookie with an expiration time. */
export function sessionCookie() {
  const expires = Math.floor(Date.now() / 1000) + SESSION_SECONDS;
  const session = expires + '.' + randomBytes(16).toString('hex');
  return `${COOKIE_NAME}=${session}.${signature(session).toString('hex')}; Max-Age=${SESSION_SECONDS}; HttpOnly; Secure; SameSite=Strict`;
}

/** Checks the signature and expiration of the session cookie. */
export function hasSession(request: IncomingMessage) {
  const cookie = request.headers.cookie
    ?.split(';')
    .map(value => value.trim())
    .find(value => value.startsWith(COOKIE_NAME + '='));
  const match = /^(\d{1,12}\.[a-f0-9]{32})\.([a-f0-9]{64})$/.exec(
    cookie?.slice(COOKIE_NAME.length + 1) ?? '',
  );
  if (!match) {
    return false;
  }
  const [, session, digest] = match;
  return (
    Number(session.split('.')[0]) > Math.floor(Date.now() / 1000) &&
    timingSafeEqual(signature(session), Buffer.from(digest, 'hex'))
  );
}
