import {once} from 'node:events';
import {performance} from 'node:perf_hooks';
import {setTimeout as delay} from 'node:timers/promises';
import type {ReplayEvent, ReplayShift, ReplayUpdate} from '../replay_api.js';
import {shiftEvents} from './database.js';

/** Mutable playback controls shared with the HTTP handler. */
export interface Run {
  speed: number;
  pauseRequested: boolean;
  changed: AbortController;
}

/** Settings for replaying one driver's feed. */
export interface ReplayConfig {
  driverId: string;
  shift: ReplayShift;
  speed: number;
  datasetSchema?: string;
  background?: boolean;
}

type Publish = (event: ReplayUpdate) => Promise<void>;

function clockTime(position: number) {
  return new Date(position).toISOString().slice(0, 19);
}

/** Plays shift events at source intervals using a caller-provided transport. */
export async function playShift(
  config: Pick<ReplayConfig, 'driverId' | 'shift' | 'datasetSchema'>,
  run: Run,
  publish: Publish,
  deliver: (time: string, event: ReplayEvent) => Promise<void>,
  signal: AbortSignal,
) {
  let position = Date.parse(config.shift.start + 'Z');
  let anchor = performance.now();

  async function waitUntil(time: string) {
    const target = Date.parse(time + 'Z');
    while (true) {
      signal.throwIfAborted();
      const changed = run.changed.signal;
      const wait = AbortSignal.any([signal, changed]);
      const now = performance.now();
      const speed = run.speed;
      if (run.pauseRequested) {
        if (speed > 0) position = Math.min(target, position + (now - anchor) * speed);
        const time = clockTime(position);
        await publish({event: 'paused', time, message: 'Воспроизведение приостановлено'});
        try {
          if (!changed.aborted) await once(changed, 'abort', {signal});
        } catch {
          signal.throwIfAborted();
        }
        anchor = performance.now();
        await publish({event: 'resumed', time, speed: run.speed, message: 'Воспроизведение продолжено'});
        continue;
      }
      const remaining = speed === 0 ? 0 : (target - position) / speed - (now - anchor);
      if (remaining <= 0) {
        if (speed > 0) anchor += (target - position) / speed;
        position = target;
        return;
      }
      try {
        await delay(Math.min(remaining, 2147483647), undefined, {signal: wait});
      } catch {
        signal.throwIfAborted();
      }
    }
  }

  for await (const event of shiftEvents(
    config.datasetSchema, config.driverId, config.shift, signal,
  )) {
    await waitUntil(event.source_ts);
    await deliver(event.source_ts.slice(0, 19), event);
  }
}

/** Replays a shift in the simulator console and publishes its journal. */
export async function simulate(
  config: ReplayConfig,
  run: Run,
  publish: Publish,
  signal: AbortSignal,
) {
  let count = 0;
  let lastTime = config.shift.start;
  const journalEvents = {
    shift_start: 'shiftStart',
    shift_end: 'shiftEnd',
    feed_snapshot: 'ack',
    notification: 'send',
    notification_reaction: 'send',
    bid: 'respond',
    driver_selected: 'assigned',
    trip_completed: 'complete',
    trip_cancelled: 'cancel',
  } as const;
  await playShift(config, run, publish, async (time, event) => {
    lastTime = time;
    count++;
    await publish({
      event: journalEvents[event.type], time, sent: count, accepted: count,
      replayEvent: event,
      ...(event.type === 'shift_start' ? {activeShifts: 1} : {}),
      ...(event.type === 'shift_end' ? {activeShifts: 0} : {}),
      ...(event.type === 'feed_snapshot' ? {snapshot: event.data} : {}),
      message: event.type === 'feed_snapshot'
        ? `Воспроизведён снимок ленты: ${event.data.orders.length} заказов`
        : event.type,
    });
  }, signal);
  await publish({
    event: 'done', time: lastTime, activeShifts: 0,
    message: `Смена завершена. Воспроизведено событий: ${count}`,
  });
}
