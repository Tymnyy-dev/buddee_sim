import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { createWriteStream } from 'node:fs'
import { mkdir, readdir, readFile, rename, rm, stat, statfs, truncate, writeFile } from 'node:fs/promises'
import type { IncomingMessage } from 'node:http'
import { join } from 'node:path'
import { pipeline } from 'node:stream/promises'
import pg from 'pg'
import { datasetFiles, uploadChunkBytes, type Dataset, type DatasetFile } from '../web/dataset-api.js'

const GiB = 1024 ** 3
const minimumImportBytes = Number(process.env.DATASET_MIN_FREE_BYTES ?? 10 * GiB)
if (!Number.isSafeInteger(minimumImportBytes) || minimumImportBytes < 0) {
  throw new Error('DATASET_MIN_FREE_BYTES must be a nonnegative integer')
}
const datasetId = /^[a-f0-9]{32}$/
const importUrl = process.env.DATASET_IMPORT_DATABASE_URL
const storage = process.env.DATASET_STORAGE ?? '/var/lib/buddee-datasets'
const reader = process.env.DATASET_REPLAY_READER ?? 'buddee_sim'
const pool = importUrl ? new pg.Pool({ connectionString: importUrl, connectionTimeoutMillis: 5000 }) : undefined
const busy = new Set<string>()
const leases = new Map<string, number>()
let importing = false
let recovery: Promise<void> | undefined

export const uploadsEnabled = pool !== undefined

export class DatasetError extends Error {
  constructor(public status: number, message: string) {
    super(message)
  }
}

function directory(id: string) {
  if (!datasetId.test(id)) throw new DatasetError(404, 'Набор не найден')
  return join(storage, id)
}

function schema(id: string) {
  directory(id)
  return `dataset_${id}`
}

async function read(id: string): Promise<Dataset> {
  try {
    return JSON.parse(await readFile(join(directory(id), 'dataset.json'), 'utf8'))
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error
    throw new DatasetError(404, 'Набор не найден')
  }
}

async function save(dataset: Dataset) {
  const path = join(directory(dataset.id), 'dataset.json')
  await writeFile(path + '.tmp', JSON.stringify(dataset), { mode: 0o600 })
  await rename(path + '.tmp', path)
}

async function fileSize(path: string) {
  try {
    return (await stat(path)).size
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return 0
    throw error
  }
}

async function offsets(dataset: Dataset) {
  for (const file of datasetFiles) {
    dataset.files[file].uploaded = dataset.state === 'ready'
      ? dataset.files[file].size
      : await fileSize(join(directory(dataset.id), file))
  }
  return dataset
}

async function discardFiles(id: string) {
  for (const file of datasetFiles) await rm(join(directory(id), file), { force: true })
}

async function drop(dataset: Dataset) {
  await pool!.query(`DROP SCHEMA IF EXISTS "${schema(dataset.id)}" CASCADE`)
  await rm(directory(dataset.id), { recursive: true, force: true })
}

async function schemaCommitted(id: string) {
  const { rows: [result] } = await pool!.query('SELECT to_regnamespace($1) IS NOT NULL AS committed', [schema(id)])
  return Boolean(result.committed)
}

async function initialize() {
  await mkdir(storage, { recursive: true, mode: 0o700 })
  for (const id of await readdir(storage)) {
    if (!datasetId.test(id)) continue
    let dataset
    try {
      dataset = await read(id)
    } catch (error) {
      if (!(error instanceof DatasetError)) throw error
      await rm(directory(id), { recursive: true, force: true })
      continue
    }
    if (dataset.state === 'deleting') await drop(dataset)
    if (dataset.state === 'importing') {
      const committed = await schemaCommitted(id)
      dataset.state = committed ? 'ready' : 'failed'
      dataset.message = committed ? undefined : 'Импорт прервался. Запустите его повторно.'
      await save(dataset)
    }
    if (dataset.state === 'ready') await discardFiles(id)
  }
}

async function ready() {
  if (!pool) throw new DatasetError(503, 'Загрузка наборов отключена')
  recovery ??= initialize().catch(error => {
    recovery = undefined
    throw error
  })
  await recovery
}

async function locked<T>(id: string, action: () => Promise<T>) {
  if (busy.has(id)) throw new DatasetError(409, 'Набор занят. Повторите запрос.')
  busy.add(id)
  try {
    return await action()
  } finally {
    busy.delete(id)
  }
}

export async function listDatasets() {
  if (!uploadsEnabled) return []
  await ready()
  const results: Dataset[] = []
  for (const id of await readdir(storage)) {
    if (!datasetId.test(id)) continue
    try {
      results.push(await offsets(await read(id)))
    } catch (error) {
      if (!(error instanceof DatasetError) || error.status !== 404) throw error
    }
  }
  return results.sort((a, b) => a.name.localeCompare(b.name, 'ru'))
}

export async function createDataset(input: Record<string, unknown>) {
  await ready()
  const name = typeof input.name === 'string' ? input.name.trim() : ''
  const manifest = input.files as Dataset['files'] | undefined
  if (!name || name.length > 100 || !manifest || Object.keys(manifest).length !== datasetFiles.length) {
    throw new DatasetError(400, 'Укажите название и семь CSV-файлов')
  }

  const files = {} as Dataset['files']
  for (const file of datasetFiles) {
    const entry = manifest[file]
    if (!entry || !Number.isSafeInteger(entry.size) || entry.size <= 0 || entry.size > 4 * GiB ||
        !Number.isSafeInteger(entry.modified) || entry.modified < 0) {
      throw new DatasetError(400, `Некорректный файл ${file}. Максимальный размер — 4 ГиБ.`)
    }
    files[file] = { size: entry.size, modified: entry.modified, uploaded: 0 }
  }
  if (Object.values(files).reduce((sum, file) => sum + file.size, 0) > 5 * GiB) {
    throw new DatasetError(400, 'Максимальный размер набора — 5 ГиБ')
  }

  const dataset: Dataset = { id: randomUUID().replaceAll('-', ''), name, state: 'uploading', files }
  return locked(dataset.id, async () => {
    await mkdir(directory(dataset.id), { mode: 0o700 })
    await save(dataset)
    return dataset
  })
}

export async function uploadPart(id: string, file: DatasetFile, request: IncomingMessage) {
  await ready()
  return locked(id, async () => {
    const dataset = await read(id)
    const path = join(directory(id), file)
    const offset = Number(request.headers['upload-offset'] ?? NaN)
    const length = Number(request.headers['content-length'] ?? NaN)
    const uploaded = await fileSize(path)
    if (dataset.state !== 'uploading' || offset !== uploaded) {
      throw new DatasetError(409, 'Смещение загрузки изменилось. Обновите данные набора.')
    }
    if (!Number.isSafeInteger(length) || length <= 0 || length > uploadChunkBytes ||
        offset + length > dataset.files[file].size) {
      throw new DatasetError(400, 'Некорректный размер части файла')
    }
    const space = await statfs(storage)
    if (space.bavail * space.bsize < length + 256 * 1024 ** 2) {
      throw new DatasetError(507, 'Недостаточно места для загрузки')
    }
    try {
      await pipeline(request, createWriteStream(path, { flags: 'a', mode: 0o600 }))
      if (!request.complete || await fileSize(path) !== offset + length) {
        throw new DatasetError(400, 'Часть файла получена не полностью')
      }
    } catch (error) {
      await truncate(path, uploaded).catch((failure: NodeJS.ErrnoException) => {
        if (failure.code !== 'ENOENT') throw failure
      })
      throw error
    }
    return { uploaded: offset + length }
  })
}

async function importCsv(dataset: Dataset) {
  const url = new URL(importUrl!)
  const child = spawn('python3', [
    '/app/import_data.py', '--data-dir', directory(dataset.id), '--schema', schema(dataset.id),
    '--replay-reader', reader, '--psql-command', 'psql',
  ], {
    stdio: ['ignore', 'ignore', 'pipe'],
    env: {
      ...process.env, PGHOST: url.hostname, PGPORT: url.port || '5432',
      PGDATABASE: decodeURIComponent(url.pathname.slice(1)),
      PGUSER: decodeURIComponent(url.username), PGPASSWORD: decodeURIComponent(url.password),
    },
  })
  let details = ''
  child.stderr.setEncoding('utf8').on('data', chunk => {
    details = (details + chunk).slice(-3000)
  })
  await new Promise<void>((resolve, reject) => {
    child.once('error', reject)
    child.once('close', code => {
      if (code === 0) resolve()
      else reject(new Error(details.trim() || 'Импорт прервался'))
    })
  })
}

async function performImport(dataset: Dataset) {
  try {
    try {
      await importCsv(dataset)
      dataset.state = 'ready'
    } catch (error) {
      if (await schemaCommitted(dataset.id)) {
        dataset.state = 'ready'
      } else {
        dataset.state = 'failed'
        dataset.message = error instanceof Error ? error.message : String(error)
      }
    }
    await save(dataset)
    if (dataset.state === 'ready') await discardFiles(dataset.id)
  } finally {
    importing = false
  }
}

export async function startImport(id: string) {
  await ready()
  return locked(id, async () => {
    const dataset = await offsets(await read(id))
    if (!['uploading', 'failed'].includes(dataset.state) || importing) {
      throw new DatasetError(409, 'Импорт уже выполняется или набор готов')
    }
    if (datasetFiles.some(file => dataset.files[file].uploaded !== dataset.files[file].size)) {
      throw new DatasetError(409, 'Сначала загрузите все семь файлов')
    }
    const space = await statfs(storage)
    if (space.bavail * space.bsize < minimumImportBytes) {
      const required = (minimumImportBytes / GiB).toLocaleString('ru-RU')
      throw new DatasetError(507, `Для импорта требуется свободное место: ${required} ГиБ`)
    }
    if (importing) throw new DatasetError(409, 'Дождитесь завершения текущего импорта')
    importing = true
    dataset.state = 'importing'
    delete dataset.message
    try {
      await save(dataset)
    } catch (error) {
      importing = false
      throw error
    }
    void performImport(dataset).catch(error => {
      recovery = undefined
      console.error('Dataset import:', error)
    })
    return dataset
  })
}

export async function deleteDataset(id: string) {
  await ready()
  return locked(id, async () => {
    const dataset = await read(id)
    if (dataset.state === 'importing' || leases.has(id)) {
      throw new DatasetError(409, 'Набор используется')
    }
    dataset.state = 'deleting'
    await save(dataset)
    await drop(dataset)
  })
}

export async function leaseDataset(id: string) {
  await ready()
  return locked(id, async () => {
    if ((await read(id)).state !== 'ready') throw new DatasetError(409, 'Набор ещё не готов')
    leases.set(id, (leases.get(id) ?? 0) + 1)
    return {
      schema: schema(id),
      release() {
        const count = leases.get(id) ?? 0
        if (count <= 1) leases.delete(id)
        else leases.set(id, count - 1)
      },
    }
  })
}
