import {createHmac, randomUUID} from 'node:crypto';
import WebSocket, {type ClientOptions, type RawData} from 'ws';
import {REPLAY_KEY} from './settings.js';

interface BackendMessage {
  type: string;
  requestId?: string;
  actor?: {role: string; id: string};
  orderId?: string;
  code?: string;
  message?: string;
}

/** Commands sent to the backend during replay. */
export type BackendCommand =
  | {
      type: 'order.create';
      pickup: string;
      destination: string;
      price: number;
      replayAt: string;
    }
  | {
      type: 'order.respond';
      orderId?: string;
      decision: 'accept' | 'counter';
      price?: number | null;
      replayAt: string;
    }
  | {
      type: 'order.select';
      orderId?: string;
      driverId: string;
      price?: number | null;
    }
  | {type: 'order.cancel' | 'order.complete'; orderId?: string};

/** Indicates a transport failure before a command could be sent. */
export class SocketConnectionError extends Error {}

/** Describes a closed socket, including the peer's close code when available. */
export function socketClosed(socket?: WebSocket) {
  return new SocketConnectionError(
    (socket && socketFailures.get(socket)) ?? 'WebSocket закрыт',
  );
}

const socketFailures = new WeakMap<WebSocket, string>();

/** Waits for the next matching backend message until timeout or abort. */
export function nextMessage(
  socket: WebSocket,
  predicate: (message: BackendMessage) => boolean,
  signal: AbortSignal,
) {
  return new Promise<BackendMessage>((resolve, reject) => {
    const timeout = setTimeout(
      () => finish(new SocketConnectionError('Сервер не ответил за 10 секунд')),
      10000,
    );
    function abort() {
      finish(signal.reason);
    }
    function closed() {
      finish(socketClosed(socket));
    }
    function failed(error: Error) {
      finish(new SocketConnectionError(
        `Ошибка соединения WebSocket: ${error.message}`,
      ));
    }

    function received(data: RawData) {
      try {
        const message: BackendMessage = JSON.parse(data.toString());
        if (predicate(message)) {
          finish(null, message);
        }
      } catch (error) {
        finish(error);
      }
    }

    function finish(error: unknown, message?: BackendMessage) {
      clearTimeout(timeout);
      signal.removeEventListener('abort', abort);
      socket.off('message', received);
      socket.off('close', closed);
      socket.off('error', failed);
      if (message) {
        resolve(message);
      } else {
        reject(error);
      }
    }

    socket.on('message', received);
    socket.once('close', closed);
    socket.once('error', failed);
    signal.addEventListener('abort', abort, {once: true});
    if (signal.aborted) {
      abort();
    }
  });
}

/** Opens a backend socket with default handshake and payload limits. */
export function openSocket(url: URL, options: ClientOptions = {}) {
  const socket = new WebSocket(url, {
    handshakeTimeout: 10000,
    maxPayload: 4 * 1024 * 1024,
    ...options,
  });
  socket.on('error', (error: Error) => {
    socketFailures.set(socket, `Ошибка соединения WebSocket: ${error.message}`);
  });
  socket.once('close', (code: number, reason: Buffer) => {
    if (!socketFailures.has(socket)) {
      const detail = reason.length ? `: ${reason.toString()}` : '';
      socketFailures.set(socket, `WebSocket закрыт (код ${code})${detail}`);
    }
  });
  return socket;
}

/** Sends a command and waits for its correlated reply. */
export async function sendCommand(
  socket: WebSocket,
  command: BackendCommand,
  signal: AbortSignal,
  onSend?: () => Promise<void>,
) {
  signal.throwIfAborted();
  if (socket.readyState !== WebSocket.OPEN) {
    throw socketClosed(socket);
  }
  const requestId = randomUUID();
  const result = nextMessage(
    socket,
    message =>
      message.requestId === requestId &&
      ['ack', 'error'].includes(message.type),
    signal,
  ).catch(error => {
    signal.throwIfAborted();
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(
      `${command.type} (${requestId}): результат неизвестен. ${message}`,
      {cause: error},
    );
  });
  socket.send(JSON.stringify({...command, requestId}), error => {
    if (error) {
      socket.terminate();
    }
  });
  const [reply] = await Promise.all([result, onSend?.()]);
  return reply;
}

/** Sends a command over a short-lived historical driver session. */
export async function driverCommand(
  url: URL,
  driverId: string,
  command: BackendCommand,
  signal: AbortSignal,
) {
  signal.throwIfAborted();
  if (!REPLAY_KEY) {
    throw new Error('REPLAY_DRIVER_KEY is missing');
  }
  const signature = createHmac('sha256', Buffer.from(REPLAY_KEY, 'hex'))
    .update(driverId)
    .digest('hex');
  const socket = openSocket(url, {
    headers: {Authorization: `Bearer ${driverId}_${signature}`},
  });
  try {
    const {actor} = await nextMessage(
      socket,
      message => message.type === 'session.ready',
      signal,
    );
    if (actor?.role !== 'driver' || actor.id !== driverId) {
      throw new Error('Бэкенд не открыл сессию исторического водителя');
    }
    return await sendCommand(socket, command, signal);
  } finally {
    socket.terminate();
  }
}
