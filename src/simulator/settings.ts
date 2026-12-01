/** Backend WebSocket URL offered by default. */
export const DEFAULT_ENDPOINT =
  process.env.BACKEND_WS_URL ?? 'ws://127.0.0.1:8080/ws';

/** Hex-encoded key for opening historical driver sessions. */
export const REPLAY_KEY = process.env.REPLAY_DRIVER_KEY;
if (REPLAY_KEY && !/^[a-f0-9]{64}$/.test(REPLAY_KEY)) {
  throw new Error('REPLAY_DRIVER_KEY must be a 32-byte lowercase hex key');
}
