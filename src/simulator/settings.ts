/** Hex-encoded key for authenticating the internal replay service. */
export const REPLAY_KEY = process.env.REPLAY_DRIVER_KEY;
if (REPLAY_KEY && !/^[a-f0-9]{64}$/.test(REPLAY_KEY)) {
  throw new Error('REPLAY_DRIVER_KEY must be a 32-byte lowercase hex key');
}
