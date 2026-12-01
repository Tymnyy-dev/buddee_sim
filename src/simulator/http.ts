import {randomUUID} from 'node:crypto';
import {once} from 'node:events';
import {readFile} from 'node:fs/promises';
import type {IncomingMessage, ServerResponse} from 'node:http';
import {DATASET_FILES} from '../web/dataset_api.js';
import type {BackgroundReplay, Counter, ReplayUpdate} from '../replay_api.js';
import {
  acceptsKey,
  ACCESS_REQUIRED,
  hasSession,
  sessionCookie,
} from './access.js';
import {orderRange} from './database.js';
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
import {parseTime, simulate, type ReplayConfig, type Run} from './replay.js';
import {DEFAULT_ENDPOINT, REPLAY_KEY} from './settings.js';

interface ActiveRun extends Run {
  controller: AbortController;
}

const runs = new Map<string, ActiveRun>();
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

function readConfig({
  endpoint,
  from,
  speed,
  excludeDrivers = '',
}: Record<string, unknown>): ReplayConfig {
  const url = new URL(String(endpoint));
  if (
    !['ws:', 'wss:'].includes(url.protocol) ||
    url.username ||
    url.password ||
    url.hash
  ) {
    throw new Error('Укажите корректный адрес ws:// или wss://');
  }
  if (REPLAY_KEY && url.href !== new URL(DEFAULT_ENDPOINT).href) {
    throw new Error(
      'Для воспроизведения назначений используйте адрес из BACKEND_WS_URL',
    );
  }
  const fromTime = parseTime(from);
  if (typeof from !== 'string' || !Number.isFinite(fromTime)) {
    throw new Error('Укажите дату и время начала');
  }
  validateSpeed(speed);

  if (typeof excludeDrivers !== 'string') {
    throw new Error('Укажите ID водителей текстом');
  }
  const excludedDriverIds = excludeDrivers.split(/[\s,;]+/).filter(Boolean);
  if (
    excludedDriverIds.some(
      id =>
        !/^\d{1,19}$/.test(id) ||
        BigInt(id) < 1n ||
        BigInt(id) > 9223372036854775807n,
    )
  ) {
    throw new Error('ID водителей должны быть положительными целыми числами');
  }

  return {url, from, fromTime, speed, excludedDriverIds};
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
      json(response, 200, {
        enabled: UPLOADS_ENABLED,
        datasets: await listDatasets(),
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

/** Handles simulator API requests and serves the web UI. */
export async function handle(
  request: IncomingMessage,
  response: ServerResponse,
) {
  const url = new URL(request.url ?? '/', 'http://localhost');
  const path = url.pathname;
  if (ACCESS_REQUIRED) {
    response.setHeader('Cache-Control', 'no-store');
    if (
      path === '/login' &&
      (request.method === 'GET' || request.method === 'POST')
    ) {
      await handleLogin(request, response);
      return;
    }
    if (!hasSession(request)) {
      if (request.method === 'GET' && path === '/') {
        response
          .writeHead(303, {Location: './login', 'Cache-Control': 'no-store'})
          .end();
      } else {
        response.writeHead(401, {'Cache-Control': 'no-store'}).end();
      }
      return;
    }
  }

  if (path === '/api/datasets' || path.startsWith('/api/datasets/')) {
    await handleDatasets(request, response, path);
    return;
  }
  if (request.method === 'GET' && path === '/api/orders-range') {
    let lease: Awaited<ReturnType<typeof leaseDataset>> | undefined;
    try {
      const id = url.searchParams.get('dataset');
      if (id) {
        lease = await leaseDataset(id);
      }
      const range = await orderRange(lease?.schema);
      response
        .writeHead(200, {'Content-Type': 'application/json; charset=utf-8'})
        .end(JSON.stringify(range));
    } catch (error) {
      json(response, error instanceof DatasetError ? error.status : 500, {
        message:
          error instanceof DatasetError
            ? error.message
            : `Не удалось прочитать заказы из PostgreSQL: ${errorMessage(error)}`,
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

  const control = /^\/api\/run\/([a-f0-9-]{36})\/(pause|resume|stop)$/.exec(path);
  if (request.method !== 'POST' || (path !== '/api/run' && !control)) {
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

  const controller = new AbortController();

  let config;
  let runInBackground = false;
  let lease: Awaited<ReturnType<typeof leaseDataset>> | undefined;
  try {
    const input = await readJson(request);
    config = readConfig(input);
    runInBackground = input.background === true;
    if (input.dataset !== undefined && input.dataset !== '') {
      if (typeof input.dataset !== 'string') {
        throw new DatasetError(400, 'Некорректный набор');
      }
      lease = await leaseDataset(input.dataset);
      config.datasetSchema = lease.schema;
    }
  } catch (error) {
    json(response, error instanceof DatasetError ? error.status : 400, {
      message: errorMessage(error),
    });
    return;
  }

  if (response.destroyed) {
    lease?.release();
    return;
  }
  const runId = randomUUID();
  const run: ActiveRun = {
    controller,
    speed: config.speed,
    pauseRequested: false,
    changed: new AbortController(),
  };
  runs.set(runId, run);
  if (runInBackground) {
    const snapshot: BackgroundReplay = {
      offset: 0,
      events: [],
      counters: {},
      speed: config.speed,
    };
    backgroundRuns.set(runId, snapshot);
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
          record(event);
        },
        controller.signal,
      );
    } catch (error) {
      record(controller.signal.aborted
        ? {
            event: 'stop',
            message: 'Запуск остановлен. Созданные заказы остались на бэкенде.',
          }
        : {event: 'error', message: errorMessage(error)});
    } finally {
      runs.delete(runId);
      lease?.release();
      setTimeout(() => backgroundRuns.delete(runId), RESULT_RETENTION_MS).unref();
    }
    return;
  }

  response.once('close', () => controller.abort());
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
    await simulate(config, run, publish, controller.signal);
  } catch (error) {
    if (!controller.signal.aborted) {
      response.write(
        JSON.stringify({event: 'error', message: errorMessage(error)}) + '\n',
      );
    }
  } finally {
    runs.delete(runId);
    lease?.release();
    response.end();
  }
}
