import {randomUUID, timingSafeEqual} from 'node:crypto';
import {once} from 'node:events';
import {readFile} from 'node:fs/promises';
import type {IncomingMessage, ServerResponse} from 'node:http';
import {DATASET_FILES} from '../web/dataset_api.js';
import type {BackgroundReplay, Counter, ReplayUpdate} from '../replay_api.js';
import {
  acceptsKey,
  hasSession,
  sessionCookie,
} from './access.js';
import {driverShifts} from './database.js';
import {
  createDataset,
  DatasetError,
  deleteDataset,
  leaseDataset,
  listDatasets,
  startImport,
  uploadPart,
  UPLOADS_ENABLED,
} from './datasets.js';
import {playShift, simulate, type ReplayConfig, type Run} from './replay.js';
import {openPublisher, prepareReplay, ReplayBusy} from './publisher.js';
import {REPLAY_KEY} from './settings.js';

interface ActiveRun extends Run {
  controller: AbortController;
}

const runs = new Map<string, ActiveRun>();
const runsByDriver = new Map<string, string>();
const backgroundRuns = new Map<string, BackgroundReplay>();
const COUNTERS: readonly Counter[] = [
  'sent', 'accepted', 'assigned', 'rejected', 'activeShifts',
];
const JOURNAL_LIMIT = 500;
const RESULT_RETENTION_MS = 60 * 60 * 1000;

const ASSETS = new Map<string, [string, string]>([
  ['/', ['../../src/web/index.html', 'text/html']],
  ['/dataset-api.js', ['../web/dataset_api.js', 'text/javascript']],
  ['/dataset_api.js', ['../web/dataset_api.js', 'text/javascript']],
  ['/datasets.js', ['../web/datasets.js', 'text/javascript']],
  ['/app.js', ['../web/app.js', 'text/javascript']],
  ['/style.css', ['../../src/web/style.css', 'text/css']],
]);

function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : String(error);
}

async function readJson(
  request: IncomingMessage,
): Promise<Record<string, unknown>> {
  let body = '';
  for await (const chunk of request) {
    body += chunk;
    if (body.length > 32768) {
      throw new Error('Слишком большой запрос');
    }
  }

  return body ? JSON.parse(body) : {};
}

function validateSpeed(speed: unknown): asserts speed is number {
  if (
    typeof speed !== 'number' ||
    !Number.isFinite(speed) ||
    (speed !== 0 && (speed < 1 || speed > 10000))
  ) {
    throw new Error(
      'Скорость должна быть от 1 до 10000 или 0 для запуска без пауз',
    );
  }
}

function historicalId(value: unknown): string {
  if (typeof value !== 'string' || !/^\d{1,19}$/.test(value) ||
      BigInt(value) < 1n || BigInt(value) > 9223372036854775807n) {
    throw new Error('Укажите положительный числовой ID');
  }
  return BigInt(value).toString();
}

async function handleLogin(request: IncomingMessage, response: ServerResponse) {
  const submitted = request.method === 'POST';
  if (submitted) {
    if (
      request.headers['sec-fetch-site'] === 'cross-site' ||
      request.headers['content-type'] !== 'application/x-www-form-urlencoded'
    ) {
      response.writeHead(403).end();
      return;
    }
    let body = '';
    for await (const chunk of request) {
      body += chunk;
      if (body.length > 1024) {
        response.writeHead(413).end();
        return;
      }
    }
    if (acceptsKey(new URLSearchParams(body).get('key') ?? '')) {
      response
        .writeHead(303, {
          Location: './',
          'Set-Cookie': sessionCookie(),
          'Cache-Control': 'no-store',
        })
        .end();
      return;
    }
  }

  const page = await readFile(
    new URL('../../src/web/login.html', import.meta.url),
    'utf8',
  );
  response
    .writeHead(submitted ? 401 : 200, {
      'Content-Type': 'text/html; charset=utf-8',
      'Cache-Control': 'no-store',
      'Content-Security-Policy':
        "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
    })
    .end(
      submitted
        ? page.replace(
            '<!-- login-error -->',
            '<p role="alert">Неверный ключ доступа.</p>',
          )
        : page,
    );
}

function json(response: ServerResponse, status: number, data: unknown) {
  response
    .writeHead(status, {'Content-Type': 'application/json; charset=utf-8'})
    .end(JSON.stringify(data));
}

async function handleDatasets(
  request: IncomingMessage,
  response: ServerResponse,
  path: string,
) {
  if (request.headers['sec-fetch-site'] === 'cross-site') {
    response.writeHead(403).end();
    return;
  }
  const match = /^\/api\/datasets\/([a-f0-9]{32})(?:\/([^/]+))?$/.exec(path);
  const [, id, action] = match ?? [];
  const file = DATASET_FILES.find(name => name === action);
  try {
    if (path === '/api/datasets' && request.method === 'GET') {
      const admin = hasSession(request);
      const datasets = await listDatasets();
      json(response, 200, {
        enabled: UPLOADS_ENABLED,
        admin,
        datasets: admin ? datasets : datasets.filter(dataset => dataset.state === 'ready'),
      });
    } else if (
      path === '/api/datasets' &&
      request.method === 'POST' &&
      request.headers['content-type'] === 'application/json'
    ) {
      let input;
      try {
        input = await readJson(request);
      } catch {
        throw new DatasetError(400, 'Некорректное описание набора');
      }
      if (!input || typeof input !== 'object') {
        throw new DatasetError(400, 'Некорректное описание набора');
      }
      json(response, 201, await createDataset(input));
    } else if (id && action === 'import' && request.method === 'POST') {
      json(response, 202, await startImport(id));
    } else if (id && !action && request.method === 'DELETE') {
      await deleteDataset(id);
      response.writeHead(204).end();
    } else if (id && request.method === 'PUT' && file) {
      json(response, 200, await uploadPart(id, file, request));
    } else {
      response.writeHead(404).end();
    }
  } catch (error) {
    if (!(error instanceof DatasetError)) {
      console.error('Dataset request:', error);
    }
    if (!response.destroyed) {
      json(response, error instanceof DatasetError ? error.status : 500, {
        message:
          error instanceof DatasetError
            ? error.message
            : 'Не удалось обработать набор',
      });
    }
  }
}

let lastStartedSelection: {id: string; runId: string} | undefined;

let activeStreams = 0;

async function handleReplayRequest(
  request: IncomingMessage,
  response: ServerResponse,
  url: URL,
) {
  const token = /^Bearer ([a-f0-9]{64})$/.exec(request.headers.authorization ?? '')?.[1];
  if (!REPLAY_KEY || !token ||
      !timingSafeEqual(Buffer.from(token, 'hex'), Buffer.from(REPLAY_KEY, 'hex'))) {
    response.writeHead(401).end();
    return;
  }
  if (request.method !== 'GET') {
    response.writeHead(405).end();
    return;
  }
  if (activeStreams >= 16) {
    response.writeHead(503).end();
    return;
  }
  activeStreams++;
  const controller = new AbortController();
  const {signal} = controller;
  response.once('close', () => controller.abort());
  let lease: Awaited<ReturnType<typeof leaseDataset>> | undefined;
  try {
    const dataset = url.searchParams.get('dataset');
    if (dataset) lease = await leaseDataset(dataset);
    const requestedDriver = url.searchParams.get('driverId');
    const requestedShift = url.searchParams.get('shiftId');
    let driverId: string | null;
    let shiftId: string | undefined;
    const page = Number(url.searchParams.get('page') ?? 0);
    const speed = Number(url.searchParams.get('speed') ?? 1);
    try {
      driverId = requestedDriver === null ? null : historicalId(requestedDriver);
      shiftId = requestedShift === null ? undefined : historicalId(requestedShift);
      if (!Number.isInteger(page) || page < 0 || page > 2000) throw new Error();
      if (shiftId && (!driverId || ![1, 10, 60].includes(speed))) throw new Error();
    } catch {
      throw new DatasetError(400, 'Некорректные параметры смены');
    }
    if (!shiftId) {
      const shifts = await driverShifts(driverId, lease?.schema, undefined, page);
      const datasets = dataset ? undefined : (await listDatasets())
        .filter(item => item.state === 'ready').map(({id, name}) => ({id, name}));
      json(response, 200, {shifts: shifts.slice(0, 50), more: shifts.length > 50, datasets});
      return;
    }
    if (!driverId) throw new DatasetError(400, 'Укажите водителя');
    const [shift] = await driverShifts(driverId, lease?.schema, shiftId);
    if (!shift) throw new DatasetError(404, 'Смена недоступна');
    signal.throwIfAborted();
    response.writeHead(200, {
      'Content-Type': 'application/x-ndjson; charset=utf-8',
      'Cache-Control': 'no-store',
      'X-Accel-Buffering': 'no',
    });
    response.flushHeaders();
    const heartbeat = setInterval(() => {
      if (!response.writableNeedDrain) response.write('\n');
    }, 15000);
    try {
      const run = {speed, changed: new AbortController(), pauseRequested: false};
      const full = url.searchParams.get('format') === 'events';
      await playShift({driverId, shift, datasetSchema: lease?.schema}, run,
        async () => {}, async (time, event) => {
          if (!full && event.type !== 'feed_snapshot') return;
          const frame = full ? {type: 'replay_event', event} : {
            type: 'snapshot', snapshot: {...event.data, replay_ts: time.replace('T', ' ')},
          };
          if (!response.write(JSON.stringify(frame) + '\n')) {
            await once(response, 'drain', {signal});
          }
        }, signal);
      signal.throwIfAborted();
      response.end('{"type":"done"}\n');
    } finally {
      clearInterval(heartbeat);
    }
  } catch (error) {
    if (signal.aborted) return;
    if (response.headersSent) {
      response.end('{"type":"error"}\n');
    } else {
      json(response, error instanceof DatasetError ? error.status : 500, {
        message: error instanceof DatasetError ? error.message : 'Не удалось загрузить смену',
      });
    }
  } finally {
    activeStreams--;
    lease?.release();
  }
}

/** Handles simulator API requests and serves the web UI. */
export async function handle(
  request: IncomingMessage,
  response: ServerResponse,
) {
  const url = new URL(request.url ?? '/', 'http://localhost');
  const path = url.pathname;
  if (path === '/internal/replay') {
    await handleReplayRequest(request, response, url);
    return;
  }
  if (path === '/login' && (request.method === 'GET' || request.method === 'POST')) {
    await handleLogin(request, response);
    return;
  }

  if (path === '/api/datasets' || path.startsWith('/api/datasets/')) {
    if (request.method !== 'GET' && !hasSession(request)) {
      response.writeHead(401, {'Cache-Control': 'no-store'}).end();
      return;
    }
    await handleDatasets(request, response, path);
    return;
  }
  if (request.method === 'GET' && path === '/api/shifts') {
    let lease: Awaited<ReturnType<typeof leaseDataset>> | undefined;
    try {
      const id = url.searchParams.get('dataset');
      if (id) {
        lease = await leaseDataset(id);
      }
      const driver = url.searchParams.get('driverId');
      let driverId: string | undefined;
      if (driver !== null) {
        try {
          driverId = historicalId(driver);
        } catch (error) {
          throw new DatasetError(400, errorMessage(error));
        }
      }
      const shifts = driverId ? await driverShifts(driverId, lease?.schema) : [];
      const range = {shifts, replayEnabled: Boolean(REPLAY_KEY)};
      response
        .writeHead(200, {'Content-Type': 'application/json; charset=utf-8'})
        .end(JSON.stringify(range));
    } catch (error) {
      json(response, error instanceof DatasetError ? error.status : 500, {
        message:
          error instanceof DatasetError
            ? error.message
            : `Не удалось прочитать смены из PostgreSQL: ${errorMessage(error)}`,
      });
    } finally {
      lease?.release();
    }
    return;
  }

  const asset = ASSETS.get(path);
  if (request.method === 'GET' && asset) {
    const [file, contentType] = asset;
    const body = await readFile(new URL(file, import.meta.url));
    response
      .writeHead(200, {'Content-Type': `${contentType}; charset=utf-8`})
      .end(body);
    return;
  }

  if (request.headers['sec-fetch-site'] === 'cross-site') {
    response.writeHead(403).end();
    return;
  }
  const background = /^\/api\/run\/([a-f0-9-]{36})$/.exec(path);
  if (request.method === 'GET' && background) {
    const snapshot = backgroundRuns.get(background[1]);
    response.setHeader('Cache-Control', 'no-store');
    if (snapshot) {
      const cursor = Number(url.searchParams.get('cursor'));
      const start = Number.isSafeInteger(cursor)
        ? Math.min(Math.max(0, cursor - snapshot.offset), snapshot.events.length)
        : 0;
      json(response, 200, {
        ...snapshot,
        offset: snapshot.offset + start,
        events: snapshot.events.slice(start),
      });
    } else {
      json(response, 404, {message: 'Фоновый запуск больше недоступен'});
    }
    return;
  }

  if (path === '/api/prepare' && request.method === 'GET') {
    const id = url.searchParams.get('id');
    const started = lastStartedSelection;
    response.setHeader('Cache-Control', 'no-store');
    json(response, 200, {runId: started && started.id === id ? started.runId : undefined});
    return;
  }

  const control = /^\/api\/run\/([a-f0-9-]{36})\/(pause|resume|stop)$/.exec(path);
  if (request.method !== 'POST' ||
      (path !== '/api/run' && path !== '/api/prepare' && path !== '/api/stop' && !control)) {
    response.writeHead(404).end();
    return;
  }
  if (request.headers['content-type'] !== 'application/json') {
    response.writeHead(403).end();
    return;
  }

  if (control) {
    const [, runId, action] = control;
    let speed: unknown;
    if (action === 'resume') {
      try {
        ({speed} = await readJson(request));
        if (speed !== undefined) {
          validateSpeed(speed);
        }
      } catch (error) {
        response
          .writeHead(400, {'Content-Type': 'application/json; charset=utf-8'})
          .end(JSON.stringify({message: errorMessage(error)}));
        return;
      }
    }
    const run = runs.get(runId);
    if (!run) {
      response.writeHead(404).end();
      return;
    }
    if (action === 'stop') {
      run.controller.abort();
      response.writeHead(204).end();
      return;
    }
    const pause = action === 'pause';
    if (pause !== run.pauseRequested) {
      if (!pause && typeof speed === 'number') {
        run.speed = speed;
      }
      run.pauseRequested = pause;
      const previous = run.changed;
      run.changed = new AbortController();
      previous.abort();
    }
    response.writeHead(204).end();
    return;
  }

  if (path === '/api/stop') {
    if (!REPLAY_KEY || request.headers.authorization !== `Bearer ${REPLAY_KEY}`) {
      response.writeHead(401).end();
      return;
    }
    try {
      const input = await readJson(request);
      // Without driverId every active run is stopped: the simulator plays one driver at a time.
      const ids = input.driverId === undefined
        ? [...runs.keys()]
        : [runsByDriver.get(historicalId(input.driverId))];
      for (const id of ids) if (id) runs.get(id)?.controller.abort();
      response.writeHead(204).end();
    } catch (error) {
      json(response, 400, {message: errorMessage(error)});
    }
    return;
  }

  const preparing = path === '/api/prepare';
  if (!preparing && (!REPLAY_KEY || request.headers.authorization !== `Bearer ${REPLAY_KEY}`)) {
    response.writeHead(401).end();
    return;
  }
  const controller = new AbortController();

  let config: ReplayConfig;
  let selectionId: string | undefined;
  let lease: Awaited<ReturnType<typeof leaseDataset>> | undefined;
  try {
    const input = await readJson(request);
    const driverId = historicalId(input.driverId);
    const shiftId = historicalId(input.shiftId);
    const {speed} = input;
    validateSpeed(speed);
    if (input.dataset !== undefined && input.dataset !== '') {
      if (typeof input.dataset !== 'string') {
        throw new DatasetError(400, 'Некорректный набор');
      }
      lease = await leaseDataset(input.dataset);

    }
    const [shift] = await driverShifts(driverId, lease?.schema, shiftId);
    if (!shift) throw new DatasetError(400, 'Смена этого водителя недоступна');
    if (preparing) {
      const id = randomUUID();
      await prepareReplay({id, driverId, shiftId, start: shift.start,
        speed, dataset: input.dataset || undefined}, controller.signal);
      lease?.release();
      json(response, 200, {id});
      return;
    }
    selectionId = typeof input.selectionId === 'string' ? input.selectionId : undefined;
    config = {
      driverId, shift, speed,
      datasetSchema: lease?.schema, background: input.background === true,
    };
  } catch (error) {
    lease?.release();
    json(response, error instanceof ReplayBusy ? 409 : error instanceof DatasetError ? error.status : 400, {
      message: errorMessage(error),
    });
    return;
  }

  if (response.destroyed) {
    lease?.release();
    return;
  }
  response.once('close', () => {
    if (!config.background || !response.writableFinished) controller.abort();
  });
  let publisher: Awaited<ReturnType<typeof openPublisher>>;
  try {
    publisher = await openPublisher(config.driverId, config.shift.id, controller.signal);
  } catch (error) {
    lease?.release();
    if (!response.destroyed) {
      json(response, error instanceof ReplayBusy ? 409 : 502, {message: errorMessage(error)});
    }
    return;
  }
  const playbackSignal = AbortSignal.any([controller.signal, publisher.disconnected]);
  async function cleanup() {
    try {
      await publisher.close(controller.signal.aborted);
    } catch {
      // Closing the connection also releases the shared channel.
    }
    lease?.release();
  }

  const runId = randomUUID();
  const run: ActiveRun = {
    controller,
    speed: config.speed,
    pauseRequested: false,
    changed: new AbortController(),
  };
  runs.set(runId, run);
  runsByDriver.set(config.driverId, runId);
  if (config.background) {
    const snapshot: BackgroundReplay = {
      offset: 0,
      events: [],
      counters: {},
      speed: config.speed,
    };
    backgroundRuns.set(runId, snapshot);
    if (selectionId) lastStartedSelection = {id: selectionId, runId};
    response.setHeader('Cache-Control', 'no-store');
    json(response, 202, {id: runId});

    function record(event: ReplayUpdate) {
      snapshot.events.push(event);
      if (snapshot.events.length > JOURNAL_LIMIT) {
        snapshot.events.shift();
        snapshot.offset++;
      }
      for (const counter of COUNTERS) {
        const value = event[counter];
        if (value !== undefined) {
          snapshot.counters[counter] = value;
        }
      }
      if (event.event === 'paused') {
        snapshot.pausedAt = event.time;
      } else if (event.event === 'resumed') {
        delete snapshot.pausedAt;
        snapshot.speed = event.speed;
      } else if (
        event.event === 'done' || event.event === 'error' || event.event === 'stop'
      ) {
        snapshot.result = event.event;
      }
    }

    try {
      await simulate(
        config,
        run,
        async event => {
          controller.signal.throwIfAborted();
          await publisher.publish(event);
          record(event);
        },
        playbackSignal,
      );
    } catch (error) {
      record(controller.signal.aborted
        ? {
            event: 'stop',
            message: 'Воспроизведение остановлено.',
          }
        : {event: 'error', message: errorMessage(error)});
    } finally {
      runs.delete(runId);
      if (runsByDriver.get(config.driverId) === runId) runsByDriver.delete(config.driverId);
      await cleanup();
      setTimeout(() => backgroundRuns.delete(runId), RESULT_RETENTION_MS).unref();
    }
    return;
  }

  response.writeHead(200, {
    'Content-Type': 'application/x-ndjson; charset=utf-8',
    'X-Replay-Run': runId,
    'Cache-Control': 'no-store',
  });
  response.flushHeaders();

  async function publish(event: ReplayUpdate) {
    controller.signal.throwIfAborted();
    if (!response.write(JSON.stringify(event) + '\n')) {
      await once(response, 'drain', {signal: controller.signal});
    }
  }

  try {
    await simulate(config, run, async event => {
      await publisher.publish(event);
      await publish(event);
    }, playbackSignal);
  } catch (error) {
    if (!controller.signal.aborted) {
      response.write(
        JSON.stringify({event: 'error', message: errorMessage(error)}) + '\n',
      );
    }
  } finally {
    runs.delete(runId);
    if (runsByDriver.get(config.driverId) === runId) runsByDriver.delete(config.driverId);
    await cleanup();
    response.end();
  }
}
