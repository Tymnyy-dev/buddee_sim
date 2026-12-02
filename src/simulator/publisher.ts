import {once} from 'node:events';
import WebSocket from 'ws';
import type {ReplayUpdate} from '../replay_api.js';
import {REPLAY_KEY} from './settings.js';

/** A second operator tried to begin while the shared feed is already active. */
export class ReplayBusy extends Error {}

async function connectPublisher(initial: object, signal: AbortSignal) {
  if (!REPLAY_KEY) throw new Error('Не задан служебный ключ воспроизведения');
  const url = new URL(process.env.BACKEND_WS_URL ?? 'ws://127.0.0.1:8080/ws');
  url.pathname = '/ws/shift';
  const socket = new WebSocket(url, 'buddee.replay.publish.v1', {
    headers: {Authorization: `Bearer ${REPLAY_KEY}`}, handshakeTimeout: 5000,
  });
  socket.on('error', () => socket.terminate());
  const closed = new AbortController();
  socket.once('close', () => closed.abort(new Error('Связь с бэкендом прервана')));

  async function send(frame: object, timeout = 8000) {
    closed.signal.throwIfAborted();
    const wait = AbortSignal.any([closed.signal, AbortSignal.timeout(timeout)]);
    const reply = once(socket, 'message', {signal: wait});
    socket.send(JSON.stringify(frame), error => {
      if (error) socket.terminate();
    });
    const [data] = await reply;
    const {type, status} = JSON.parse(data.toString());
    if (type === 'publish_ack' && status === 409) {
      throw new ReplayBusy('Смена уже воспроизводится');
    }
    if (type !== 'publish_ack' || status !== 200) throw new Error('Бэкенд отклонил событие');
  }

  try {
    await once(socket, 'open', {signal});
    signal.throwIfAborted();
    await send(initial);
    signal.throwIfAborted();
  } catch (error) {
    socket.terminate();
    throw error;
  }

  return {
    disconnected: closed.signal,
    async publish(update: ReplayUpdate) {
      if (update.replayEvent) {
        const timeout = update.replayEvent.type === 'feed_snapshot' ? 120000 : undefined;
        await send({type: 'publish_event', event: update.replayEvent}, timeout);
      }
      if (update.event === 'paused' || update.event === 'resumed' || update.event === 'done') {
        await send({
          type: 'publish_state',
          status: update.event === 'paused' ? 'paused' :
            update.event === 'resumed' ? 'running' : 'done',
        });
      }
    },
    async close(stopped: boolean) {
      try {
        if (stopped && socket.readyState === WebSocket.OPEN) {
          await send({type: 'publish_state', status: 'stopped'});
        }
      } finally {
        socket.terminate();
      }
    },
  };
}

/** Reserves the shared replay channel on the backend. */
export function openPublisher(driverId: string, shiftId: string, signal: AbortSignal) {
  return connectPublisher({type: 'publish_start', driverId, shiftId}, signal);
}

/** Publishes a selection without reserving a run or playing events. */
export async function prepareReplay(selection: object, signal: AbortSignal) {
  const publisher = await connectPublisher({type: 'publish_prepare', ...selection}, signal);
  await publisher.close(false);
}
