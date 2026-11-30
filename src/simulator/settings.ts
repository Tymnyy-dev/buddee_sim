export const defaultEndpoint = process.env.BACKEND_WS_URL ?? 'ws://127.0.0.1:8080/ws'

export const replayKey = process.env.REPLAY_DRIVER_KEY
if (replayKey && !/^[a-f0-9]{64}$/.test(replayKey)) {
  throw new Error('REPLAY_DRIVER_KEY must be a 32-byte lowercase hex key')
}
