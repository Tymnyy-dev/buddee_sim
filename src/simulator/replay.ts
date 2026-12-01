import {once} from 'node:events';
import {performance} from 'node:perf_hooks';
import {setTimeout as delay} from 'node:timers/promises';
import WebSocket from 'ws';
import type {ReplayUpdate} from '../replay_api.js';
import {
  driverCommand,
  nextMessage,
  openSocket,
  sendCommand,
  socketClosed,
  SocketConnectionError,
  type BackendCommand,
} from './backend.js';
import {replayEvents} from './database.js';

/** Mutable playback controls shared with the HTTP handler. */
export interface Run {
  speed: number;
  pauseRequested: boolean;
  changed: AbortController;
}

/** Settings for replaying events from a historical dataset. */
export interface ReplayConfig {
  url: URL;
  from: string;
  fromTime: number;
  speed: number;
  excludedDriverIds: string[];
  datasetSchema?: string;
  background?: boolean;
}

type Publish = (event: ReplayUpdate) => Promise<void>;

/** Parses a timezone-free source timestamp into UTC milliseconds. */
export function parseTime(value: unknown) {
  if (
    typeof value !== 'string' ||
    !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$/.test(value)
  ) {
    return NaN;
  }
  // PostgreSQL source timestamps have no timezone. UTC arithmetic preserves their wall-clock values.
  const time = Date.parse(value + 'Z');
  return Number.isFinite(time) &&
    new Date(time).toISOString().slice(0, 19) === value
    ? time
    : NaN;
}

/** Replays historical events and publishes progress to the caller. */
export async function simulate(
  config: ReplayConfig,
  run: Run,
  publish: Publish,
  signal: AbortSignal,
) {
  let socket: WebSocket | undefined;
  let passengerId: string | undefined;
  function cancel() {
    socket?.terminate();
  }
  signal.addEventListener('abort', cancel, {once: true});

  async function retryConnection<T>(operation: () => Promise<T>): Promise<T> {
    for (const seconds of [0, 1, 2, 4, 8, 15]) {
      if (seconds > 0) {
        await delay(seconds * 1000, undefined, {signal});
      }
      signal.throwIfAborted();
      try {
        return await operation();
      } catch (error) {
        signal.throwIfAborted();
        if (
          !config.background ||
          !(error instanceof SocketConnectionError) ||
          seconds === 15
        ) {
          throw error;
        }
        await publish({
          event: 'connection',
          message: `${error.message}. Повторное подключение к бэкенду…`,
        });
      }
    }
    throw new Error('Не удалось подключиться к бэкенду');
  }

  async function connectPassenger(requireSamePassenger: boolean) {
    socket?.terminate();
    socket = openSocket(config.url);
    try {
      const {actor} = await nextMessage(
        socket,
        message => message.type === 'session.ready',
        signal,
      );
      if (actor?.role !== 'passenger' || !actor.id) {
        throw new Error('Бэкенд не открыл пассажирскую сессию');
      }
      if (requireSamePassenger && passengerId !== actor.id) {
        throw new Error(
          'Бэкенд выдал новый ID пассажира. Продолжение невозможно: ' +
          'в прогоне остались заказы, привязанные к прежней сессии.',
        );
      }
      await publish({
        event: 'connection',
        message: passengerId
          ? 'Пассажирское соединение восстановлено'
          : 'Пассажирская сессия открыта',
      });
      passengerId = actor.id;
    } catch (error) {
      socket.terminate();
      throw error;
    }
    return socket;
  }

  try {
    await retryConnection(() => connectPassenger(false));
    let sent = 0;
    let rejected = 0;
    let assigned = 0;
    let assignmentRejected = 0;
    const replayed = new Map<
      string | undefined,
      {orderId?: string; assigned: boolean}
    >();
    const activeShifts = new Set<string>();
    let startedAt: number | undefined;
    let anchorPosition = config.fromTime;
    let position = anchorPosition;

    async function passengerCommand(
      command: BackendCommand,
      onSend?: () => Promise<void>,
    ) {
      const attemptStartedAt = performance.now();
      if (config.background && socket?.readyState !== WebSocket.OPEN) {
        await publish({
          event: 'connection',
          message: `${socketClosed(socket).message}. Восстанавливаем соединение…`,
        });
      }
      return retryConnection(async () => {
        let current = socket;
        if (config.background && current?.readyState !== WebSocket.OPEN) {
          current = await connectPassenger(replayed.size > 0);
          if (startedAt !== undefined) {
            startedAt += performance.now() - attemptStartedAt;
          }
        }
        if (!current) {
          throw socketClosed();
        }
        return sendCommand(current, command, signal, onSend);
      });
    }

    for await (const event of replayEvents(
      config.from,
      config.excludedDriverIds,
      signal,
      config.datasetSchema,
    )) {
      signal.throwIfAborted();
      const {
        key,
        id,
        time,
        kind,
        pickup,
        destination,
        price,
        driver,
        shift,
        fare,
        last,
      } = event;
      const timeMs = parseTime(time);
      const shiftEvent = kind === 'shiftStart' || kind === 'shiftEnd';
      if (!shiftEvent) {
        if (
          !id ||
          !Number.isFinite(timeMs) ||
          !pickup ||
          !destination ||
          price === null ||
          !Number.isInteger(price) ||
          price < 1
        ) {
          throw new Error(
            `Некорректные данные заказа ${id ?? 'без ID'} в PostgreSQL`,
          );
        }
        if (kind !== 'create' && !replayed.has(key)) {
          continue;
        }
      }

      startedAt ??= performance.now();
      while (true) {
        signal.throwIfAborted();
        if (!config.background && socket?.readyState !== WebSocket.OPEN) {
          throw socketClosed(socket);
        }
        const now = performance.now();
        const changed = run.changed.signal;
        const waitSignal = AbortSignal.any([signal, changed]);
        const speed = run.speed;
        if (run.pauseRequested) {
          const savedPosition =
            speed === 0
              ? position
              : Math.min(timeMs, anchorPosition + (now - startedAt) * speed);
          const savedTime = new Date(savedPosition).toISOString().slice(0, 19);
          await publish({
            event: 'paused',
            time: savedTime,
            message: 'Позиция воспроизведения сохранена',
          });
          try {
            if (config.background) {
              if (!waitSignal.aborted) {
                await once(waitSignal, 'abort');
              }
              signal.throwIfAborted();
            } else if (socket?.readyState === WebSocket.OPEN) {
              await once(socket, 'close', {signal: waitSignal});
            }
          } catch (error) {
            if (!changed.aborted || signal.aborted) {
              throw error;
            }
          }
          if (!config.background && socket?.readyState !== WebSocket.OPEN) {
            throw socketClosed(socket);
          }
          anchorPosition = savedPosition;
          startedAt = performance.now();
          const message =
            run.speed === 0
              ? 'Воспроизведение продолжено без пауз'
              : `Воспроизведение продолжено со скоростью ×${run.speed}`;
          await publish({
            event: 'resumed',
            time: savedTime,
            speed: run.speed,
            message,
          });
          continue;
        }
        if (speed === 0) {
          break;
        }
        const wait = startedAt + (timeMs - anchorPosition) / speed - now;
        if (wait <= 0) {
          break;
        }
        try {
          await delay(Math.min(wait, 1000), undefined, {signal: waitSignal});
        } catch (error) {
          if (!changed.aborted || signal.aborted) {
            throw error;
          }
        }
      }
      position = timeMs;

      const shiftKey = `${driver}:${shift}`;
      if (shiftEvent) {
        if (kind === 'shiftStart') {
          activeShifts.add(shiftKey);
        } else {
          activeShifts.delete(shiftKey);
        }
        await publish({
          event: kind,
          time,
          activeShifts: activeShifts.size,
          message: `Водитель №${driver} · смена №${shift}`,
        });
        continue;
      }

      if (kind === 'create' && price !== null) {
        const command: Extract<BackendCommand, {type: 'order.create'}> = {
          type: 'order.create',
          pickup: `Зона ${pickup}`,
          destination: `Зона ${destination}`,
          price,
          replayAt: new Date(timeMs).toISOString(),
        };
        const reply = await passengerCommand(command, () =>
          publish({
            event: 'send',
            time,
            sent: ++sent,
            message: `Заказ №${id} · ${command.pickup} → ${command.destination} · ${price} ₽`,
          }),
        );
        if (reply.type === 'error') {
          await publish({
            event: 'rejected',
            time,
            message: `Заказ №${id} · ${reply.code} — ${reply.message}`,
            rejected: ++rejected,
          });
        } else {
          if (last === false) {
            replayed.set(key, {orderId: reply.orderId, assigned: false});
          }
          await publish({
            event: 'ack',
            time,
            message: `Заказ №${id} → ${reply.orderId}`,
            accepted: sent - rejected,
          });
        }
        continue;
      }

      const order = replayed.get(key);
      if (!order || kind === 'create') {
        continue;
      }
      const {orderId} = order;
      if (kind === 'complete' && !order.assigned) {
        if (last) {
          replayed.delete(key);
        }
        continue;
      }
      if (kind === 'respond' && !activeShifts.has(shiftKey)) {
        if (last) {
          replayed.delete(key);
        }
        await publish({
          event: 'actionRejected',
          time,
          message: `Заказ №${id} · водитель №${driver} вне смены №${shift ?? '—'}`,
        });
        continue;
      }

      const driverId = `replay-driver-${driver}`;
      let reply;
      if (kind === 'respond') {
        reply = await retryConnection(() =>
          driverCommand(
            config.url,
            driverId,
            {
              type: 'order.respond',
              orderId,
              decision: fare === price ? 'accept' : 'counter',
              price: fare,
              replayAt: new Date(timeMs).toISOString(),
            },
            signal,
          ),
        );
      } else if (kind === 'assign') {
        reply = await passengerCommand(
          {type: 'order.select', orderId, driverId, price: fare},
        );
      } else if (kind === 'cancel') {
        reply = await passengerCommand({type: 'order.cancel', orderId});
      } else {
        reply = await retryConnection(() =>
          driverCommand(
            config.url,
            driverId,
            {type: 'order.complete', orderId},
            signal,
          ),
        );
      }

      if (last) {
        replayed.delete(key);
      }
      if (reply.type === 'error') {
        if (kind === 'assign') {
          assignmentRejected++;
        }
        await publish({
          event: 'actionRejected',
          time,
          message: `Заказ №${id} · ${reply.code} — ${reply.message}`,
        });
      } else if (kind === 'assign') {
        order.assigned = true;
        await publish({
          event: 'assigned',
          time,
          assigned: ++assigned,
          message: `Пассажир выбрал водителя №${driver} для заказа №${id} за ${fare} ₽`,
        });
      } else {
        const message =
          kind === 'cancel'
            ? `Пассажир отменил заказ №${id}`
            : kind === 'respond'
              ? `Водитель №${driver} откликнулся на заказ №${id} за ${fare} ₽`
              : `Водитель №${driver} завершил поездку по заказу №${id}`;
        await publish({event: kind, time, message});
      }
    }

    await publish({
      event: 'done',
      message: sent
        ? `Создано ${sent - rejected} из ${sent}, назначено ${assigned}, отказов в назначении ${assignmentRejected}`
        : 'Заказов за выбранный период нет',
      rejected,
    });
  } finally {
    signal.removeEventListener('abort', cancel);
    cancel();
  }
}
