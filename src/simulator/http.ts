import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { readFile } from 'node:fs/promises'
import type { IncomingMessage, ServerResponse } from 'node:http'
import type { ReplayUpdate } from '../replay-api.js'
import { acceptsKey, accessRequired, hasSession, sessionCookie } from './access.js'
import { orderRange } from './database.js'
import { parseTime, simulate, type ReplayConfig, type Run } from './replay.js'
import { defaultEndpoint, replayKey } from './settings.js'

const runs = new Map<string, Run>()

const assets = new Map<string, [string, string]>([
  ['/', ['../../src/web/index.html', 'text/html']],
  ['/app.js', ['../web/app.js', 'text/javascript']],
  ['/style.css', ['../../src/web/style.css', 'text/css']],
])

function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : String(error)
}

async function readJson(request: IncomingMessage): Promise<Record<string, unknown>> {
  let body = ''
  for await (const chunk of request) {
    body += chunk
    if (body.length > 32768) throw new Error('Слишком большой запрос')
  }

  return body ? JSON.parse(body) : {}
}

function validateSpeed(speed: unknown): asserts speed is number {
  if (typeof speed !== 'number' || !Number.isFinite(speed) || (speed !== 0 && (speed < 1 || speed > 10000))) {
    throw new Error('Скорость должна быть от 1 до 10000 или 0 для запуска без пауз')
  }
}

async function readConfig(request: IncomingMessage): Promise<ReplayConfig> {
  const { endpoint, from, speed, excludeDrivers = '' } = await readJson(request)
  const url = new URL(String(endpoint))
  if (!['ws:', 'wss:'].includes(url.protocol) || url.username || url.password || url.hash) {
    throw new Error('Укажите корректный адрес ws:// или wss://')
  }
  if (replayKey && url.href !== new URL(defaultEndpoint).href) {
    throw new Error('Для воспроизведения назначений используйте адрес из BACKEND_WS_URL')
  }
  const fromTime = parseTime(from)
  if (typeof from !== 'string' || !Number.isFinite(fromTime)) throw new Error('Укажите дату и время начала')
  validateSpeed(speed)

  if (typeof excludeDrivers !== 'string') throw new Error('Укажите ID водителей текстом')
  const excludedDriverIds = excludeDrivers.split(/[\s,;]+/).filter(Boolean)
  if (excludedDriverIds.some(id => !/^\d{1,19}$/.test(id) || BigInt(id) < 1n || BigInt(id) > 9223372036854775807n)) {
    throw new Error('ID водителей должны быть положительными целыми числами')
  }

  return { url, from, fromTime, speed, excludedDriverIds }
}

async function handleLogin(request: IncomingMessage, response: ServerResponse) {
  const submitted = request.method === 'POST'
  if (submitted) {
    if (request.headers['sec-fetch-site'] === 'cross-site' ||
        request.headers['content-type'] !== 'application/x-www-form-urlencoded') {
      response.writeHead(403).end()
      return
    }
    let body = ''
    for await (const chunk of request) {
      body += chunk
      if (body.length > 1024) {
        response.writeHead(413).end()
        return
      }
    }
    if (acceptsKey(new URLSearchParams(body).get('key') ?? '')) {
      response.writeHead(303, {
        Location: './',
        'Set-Cookie': sessionCookie(),
        'Cache-Control': 'no-store',
      }).end()
      return
    }
  }

  const page = await readFile(new URL('../../src/web/login.html', import.meta.url), 'utf8')
  response.writeHead(submitted ? 401 : 200, {
    'Content-Type': 'text/html; charset=utf-8',
    'Cache-Control': 'no-store',
    'Content-Security-Policy': "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
  }).end(submitted ? page.replace('<!-- login-error -->', '<p role="alert">Неверный ключ доступа.</p>') : page)
}

export async function handle(request: IncomingMessage, response: ServerResponse) {
  if (accessRequired) {
    response.setHeader('Cache-Control', 'no-store')
    const path = request.url?.split('?', 1)[0]
    if (path === '/login' && (request.method === 'GET' || request.method === 'POST')) {
      await handleLogin(request, response)
      return
    }
    if (!hasSession(request)) {
      if (request.method === 'GET' && path === '/') {
        response.writeHead(303, { Location: './login', 'Cache-Control': 'no-store' }).end()
      } else {
        response.writeHead(401, { 'Cache-Control': 'no-store' }).end()
      }
      return
    }
  }

  if (request.method === 'GET' && request.url === '/api/orders-range') {
    try {
      const range = await orderRange()
      response.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' }).end(JSON.stringify(range))
    } catch (error) {
      response.writeHead(500, { 'Content-Type': 'application/json; charset=utf-8' })
        .end(JSON.stringify({ message: `Не удалось прочитать заказы из PostgreSQL: ${errorMessage(error)}` }))
    }
    return
  }

  const asset = assets.get(request.url ?? '')
  if (request.method === 'GET' && asset) {
    const [file, contentType] = asset
    const body = await readFile(new URL(file, import.meta.url))
    response.writeHead(200, { 'Content-Type': `${contentType}; charset=utf-8` }).end(body)
    return
  }

  const control = /^\/api\/run\/([a-f0-9-]{36})\/(pause|resume)$/.exec(request.url ?? '')
  if (request.method !== 'POST' || (request.url !== '/api/run' && !control)) {
    response.writeHead(404).end()
    return
  }
  if (request.headers['sec-fetch-site'] === 'cross-site' ||
      request.headers['content-type'] !== 'application/json') {
    response.writeHead(403).end()
    return
  }

  if (control) {
    const [, runId, action] = control
    let speed: unknown
    if (action === 'resume') {
      try {
        ({ speed } = await readJson(request))
        if (speed !== undefined) validateSpeed(speed)
      } catch (error) {
        response.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' })
          .end(JSON.stringify({ message: errorMessage(error) }))
        return
      }
    }
    const run = runs.get(runId)
    if (!run) {
      response.writeHead(404).end()
      return
    }
    const pause = action === 'pause'
    if (pause !== run.pauseRequested) {
      if (!pause && typeof speed === 'number') run.speed = speed
      run.pauseRequested = pause
      const previous = run.changed
      run.changed = new AbortController()
      previous.abort()
    }
    response.writeHead(204).end()
    return
  }

  const controller = new AbortController()
  response.once('close', () => controller.abort())
  let config
  try {
    config = await readConfig(request)
  } catch (error) {
    response.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' })
      .end(JSON.stringify({ message: errorMessage(error) }))
    return
  }

  if (controller.signal.aborted) return
  const runId = randomUUID()
  const run = { speed: config.speed, pauseRequested: false, changed: new AbortController() }
  runs.set(runId, run)
  response.writeHead(200, {
    'Content-Type': 'application/x-ndjson; charset=utf-8',
    'X-Replay-Run': runId,
    'Cache-Control': 'no-store',
  })
  response.flushHeaders()

  async function publish(event: ReplayUpdate) {
    controller.signal.throwIfAborted()
    if (!response.write(JSON.stringify(event) + '\n')) {
      await once(response, 'drain', { signal: controller.signal })
    }
  }

  try {
    await simulate(config, run, publish, controller.signal)
  } catch (error) {
    if (!controller.signal.aborted) response.write(JSON.stringify({ event: 'error', message: errorMessage(error) }) + '\n')
  } finally {
    runs.delete(runId)
    response.end()
  }
}
