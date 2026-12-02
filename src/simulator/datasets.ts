import {spawn} from 'node:child_process';
import {randomUUID} from 'node:crypto';
import {createWriteStream} from 'node:fs';
import {
  mkdir,
  readdir,
  readFile,
  rename,
  rm,
  stat,
  statfs,
  truncate,
  writeFile,
} from 'node:fs/promises';
import type {IncomingMessage} from 'node:http';
import {join} from 'node:path';
import {pipeline} from 'node:stream/promises';
import {Pool} from 'pg';
import {
  DATASET_FILES,
  UPLOAD_CHUNK_BYTES,
  validDatasetFiles,
  type Dataset,
  type DatasetFile,
} from '../web/dataset_api.js';

const GIBIBYTE = 1024 ** 3;
const MINIMUM_IMPORT_BYTES = Number(
  process.env.DATASET_MIN_FREE_BYTES ?? 10 * GIBIBYTE,
);
if (!Number.isSafeInteger(MINIMUM_IMPORT_BYTES) || MINIMUM_IMPORT_BYTES < 0) {
  throw new Error('DATASET_MIN_FREE_BYTES must be a nonnegative integer');
}
const DATASET_ID_PATTERN = /^[a-f0-9]{32}$/;
const IMPORT_URL = process.env.DATASET_IMPORT_DATABASE_URL;
const STORAGE = process.env.DATASET_STORAGE ?? '/var/lib/buddee-datasets';
const REPLAY_READER = process.env.DATASET_REPLAY_READER ?? 'buddee_sim';
const pool = IMPORT_URL
  ? new Pool({connectionString: IMPORT_URL, connectionTimeoutMillis: 5000})
  : undefined;
const busy = new Set<string>();
const leases = new Map<string, number>();
let importing = false;
let recovery: Promise<void> | undefined;

/** Whether the server is configured to import datasets. */
export const UPLOADS_ENABLED = pool !== undefined;

/** An error that carries an HTTP status for a dataset request. */
export class DatasetError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

function directory(id: string) {
  if (!DATASET_ID_PATTERN.test(id)) {
    throw new DatasetError(404, 'Набор не найден');
  }
  return join(STORAGE, id);
}

function schema(id: string) {
  directory(id);
  return `dataset_${id}`;
}

function errorCode(error: unknown): unknown {
  return error instanceof Error && 'code' in error ? error.code : undefined;
}

async function read(id: string): Promise<Dataset> {
  try {
    return JSON.parse(
      await readFile(join(directory(id), 'dataset.json'), 'utf8'),
    );
  } catch (error) {
    if (errorCode(error) !== 'ENOENT') {
      throw error;
    }
    throw new DatasetError(404, 'Набор не найден');
  }
}

async function save(dataset: Dataset) {
  const path = join(directory(dataset.id), 'dataset.json');
  await writeFile(path + '.tmp', JSON.stringify(dataset), {mode: 0o600});
  await rename(path + '.tmp', path);
}

async function fileSize(path: string) {
  try {
    return (await stat(path)).size;
  } catch (error) {
    if (errorCode(error) === 'ENOENT') {
      return 0;
    }
    throw error;
  }
}

async function offsets(dataset: Dataset) {
  for (const file of DATASET_FILES) {
    dataset.files[file].uploaded =
      dataset.state === 'ready'
        ? dataset.files[file].size
        : await fileSize(join(directory(dataset.id), file));
  }
  return dataset;
}

async function discardFiles(id: string) {
  for (const file of DATASET_FILES) {
    await rm(join(directory(id), file), {force: true});
  }
}

async function drop(dataset: Dataset) {
  await importPool().query(
    `DROP SCHEMA IF EXISTS "${schema(dataset.id)}" CASCADE`,
  );
  await rm(directory(dataset.id), {recursive: true, force: true});
}

async function schemaCommitted(id: string) {
  const {
    rows: [result],
  } = await importPool().query(
    'SELECT to_regnamespace($1) IS NOT NULL AS committed',
    [schema(id)],
  );
  return Boolean(result.committed);
}

async function initialize() {
  await mkdir(STORAGE, {recursive: true, mode: 0o700});
  for (const id of await readdir(STORAGE)) {
    if (!DATASET_ID_PATTERN.test(id)) {
      continue;
    }
    let dataset;
    try {
      dataset = await read(id);
    } catch (error) {
      if (!(error instanceof DatasetError)) {
        throw error;
      }
      await rm(directory(id), {recursive: true, force: true});
      continue;
    }
    if (dataset.state === 'deleting') {
      await drop(dataset);
    }
    if (dataset.state === 'importing') {
      const committed = await schemaCommitted(id);
      dataset.state = committed ? 'ready' : 'failed';
      dataset.message = committed
        ? undefined
        : 'Импорт прервался. Запустите его повторно.';
      await save(dataset);
    }
    if (dataset.state === 'ready') {
      await discardFiles(id);
    }
  }
}

function importPool(): Pool {
  if (!pool) {
    throw new DatasetError(503, 'Загрузка наборов отключена');
  }
  return pool;
}

async function ready() {
  importPool();
  recovery ??= initialize().catch(error => {
    recovery = undefined;
    throw error;
  });
  await recovery;
}

async function locked<T>(id: string, action: () => Promise<T>) {
  if (busy.has(id)) {
    throw new DatasetError(409, 'Набор занят. Повторите запрос.');
  }
  busy.add(id);
  try {
    return await action();
  } finally {
    busy.delete(id);
  }
}

/** Lists available datasets with their current upload offsets. */
export async function listDatasets() {
  if (!UPLOADS_ENABLED) {
    return [];
  }
  await ready();
  const results: Dataset[] = [];
  for (const id of await readdir(STORAGE)) {
    if (!DATASET_ID_PATTERN.test(id)) {
      continue;
    }
    try {
      results.push(await offsets(await read(id)));
    } catch (error) {
      if (!(error instanceof DatasetError) || error.status !== 404) {
        throw error;
      }
    }
  }
  return results.sort((a, b) => a.name.localeCompare(b.name, 'ru'));
}

/** Validates and stores a manifest for a new dataset. */
export async function createDataset(input: Record<string, unknown>) {
  await ready();
  const name = typeof input.name === 'string' ? input.name.trim() : '';
  const manifest = input.files;
  if (
    !name ||
    name.length > 100 ||
    !manifest ||
    typeof manifest !== 'object' ||
    !validDatasetFiles(Object.keys(manifest))
  ) {
    throw new DatasetError(400, 'Укажите название и CSV полного набора или финального фрагмента');
  }

  const files: Partial<Dataset['files']> = {};
  const entries: Record<string, unknown> = Object.fromEntries(
    Object.entries(manifest),
  );
  for (const file of DATASET_FILES) {
    if (!Object.hasOwn(entries, file)) {
      files[file] = {size: 0, modified: 0, uploaded: 0};
      continue;
    }
    const entry = entries[file];
    if (
      !entry ||
      typeof entry !== 'object' ||
      !('size' in entry) ||
      typeof entry.size !== 'number' ||
      !('modified' in entry) ||
      typeof entry.modified !== 'number' ||
      !Number.isSafeInteger(entry.size) ||
      entry.size <= 0 ||
      entry.size > 4 * GIBIBYTE ||
      !Number.isSafeInteger(entry.modified) ||
      entry.modified < 0
    ) {
      throw new DatasetError(
        400,
        `Некорректный файл ${file}. Максимальный размер — 4 ГиБ.`,
      );
    }
    files[file] = {size: entry.size, modified: entry.modified, uploaded: 0};
  }
  if (
    Object.values(files).reduce((sum, file) => sum + file.size, 0) >
    5 * GIBIBYTE
  ) {
    throw new DatasetError(400, 'Максимальный размер набора — 5 ГиБ');
  }

  const dataset: Dataset = {
    id: randomUUID().replaceAll('-', ''),
    name,
    state: 'uploading',
    // The loop above fills an entry for every required CSV file.
    files: files as Dataset['files'],
  };
  return locked(dataset.id, async () => {
    await mkdir(directory(dataset.id), {mode: 0o700});
    await save(dataset);
    return dataset;
  });
}

/** Appends a file chunk and returns the next upload offset. */
export async function uploadPart(
  id: string,
  file: DatasetFile,
  request: IncomingMessage,
) {
  await ready();
  return locked(id, async () => {
    const dataset = await read(id);
    const path = join(directory(id), file);
    const offset = Number(request.headers['upload-offset'] ?? NaN);
    const length = Number(request.headers['content-length'] ?? NaN);
    const uploaded = await fileSize(path);
    if (dataset.state !== 'uploading' || offset !== uploaded) {
      throw new DatasetError(
        409,
        'Смещение загрузки изменилось. Обновите данные набора.',
      );
    }
    if (
      !Number.isSafeInteger(length) ||
      length <= 0 ||
      length > UPLOAD_CHUNK_BYTES ||
      offset + length > dataset.files[file].size
    ) {
      throw new DatasetError(400, 'Некорректный размер части файла');
    }
    const space = await statfs(STORAGE);
    if (space.bavail * space.bsize < length + 256 * 1024 ** 2) {
      throw new DatasetError(507, 'Недостаточно места для загрузки');
    }
    try {
      await pipeline(
        request,
        createWriteStream(path, {flags: 'a', mode: 0o600}),
      );
      if (!request.complete || (await fileSize(path)) !== offset + length) {
        throw new DatasetError(400, 'Часть файла получена не полностью');
      }
    } catch (error) {
      await truncate(path, uploaded).catch((failure: NodeJS.ErrnoException) => {
        if (failure.code !== 'ENOENT') {
          throw failure;
        }
      });
      throw error;
    }
    return {uploaded: offset + length};
  });
}

async function importCsv(dataset: Dataset) {
  // Imports only run after ready() confirms that the import pool is configured.
  const url = new URL(IMPORT_URL!);
  const child = spawn(
    'python3',
    [
      '/app/import_data.py',
      '--data-dir',
      directory(dataset.id),
      '--schema',
      schema(dataset.id),
      '--replay-reader',
      REPLAY_READER,
      '--psql-command',
      'psql',
    ],
    {
      stdio: ['ignore', 'ignore', 'pipe'],
      env: {
        ...process.env,
        PGHOST: url.hostname,
        PGPORT: url.port || '5432',
        PGDATABASE: decodeURIComponent(url.pathname.slice(1)),
        PGUSER: decodeURIComponent(url.username),
        PGPASSWORD: decodeURIComponent(url.password),
      },
    },
  );
  let details = '';
  child.stderr.setEncoding('utf8').on('data', chunk => {
    details = (details + chunk).slice(-3000);
  });
  await new Promise<void>((resolve, reject) => {
    child.once('error', reject);
    child.once('close', code => {
      if (code === 0) {
        resolve();
      } else {
        reject(new Error(details.trim() || 'Импорт прервался'));
      }
    });
  });
}

async function performImport(dataset: Dataset) {
  try {
    try {
      await importCsv(dataset);
      dataset.state = 'ready';
    } catch (error) {
      if (await schemaCommitted(dataset.id)) {
        dataset.state = 'ready';
      } else {
        dataset.state = 'failed';
        dataset.message =
          error instanceof Error ? error.message : String(error);
      }
    }
    await save(dataset);
    if (dataset.state === 'ready') {
      await discardFiles(dataset.id);
    }
  } finally {
    importing = false;
  }
}

/** Starts importing the uploaded files into PostgreSQL. */
export async function startImport(id: string) {
  await ready();
  return locked(id, async () => {
    const dataset = await offsets(await read(id));
    if (!['uploading', 'failed'].includes(dataset.state) || importing) {
      throw new DatasetError(409, 'Импорт уже выполняется или набор готов');
    }
    if (
      DATASET_FILES.some(
        file => dataset.files[file].uploaded !== dataset.files[file].size,
      )
    ) {
      throw new DatasetError(409, 'Сначала загрузите все файлы набора');
    }
    const space = await statfs(STORAGE);
    if (space.bavail * space.bsize < MINIMUM_IMPORT_BYTES) {
      const required = (MINIMUM_IMPORT_BYTES / GIBIBYTE).toLocaleString(
        'ru-RU',
      );
      throw new DatasetError(
        507,
        `Для импорта требуется свободное место: ${required} ГиБ`,
      );
    }
    if (importing) {
      throw new DatasetError(409, 'Дождитесь завершения текущего импорта');
    }
    importing = true;
    dataset.state = 'importing';
    delete dataset.message;
    try {
      await save(dataset);
    } catch (error) {
      importing = false;
      throw error;
    }
    void performImport(dataset).catch(error => {
      recovery = undefined;
      console.error('Dataset import:', error);
    });
    return dataset;
  });
}

/** Removes an idle dataset and its database schema. */
export async function deleteDataset(id: string) {
  await ready();
  return locked(id, async () => {
    const dataset = await read(id);
    if (dataset.state === 'importing' || leases.has(id)) {
      throw new DatasetError(409, 'Набор используется');
    }
    dataset.state = 'deleting';
    await save(dataset);
    await drop(dataset);
  });
}

/** Keeps a ready dataset available until the caller releases it. */
export async function leaseDataset(id: string) {
  await ready();
  return locked(id, async () => {
    if ((await read(id)).state !== 'ready') {
      throw new DatasetError(409, 'Набор ещё не готов');
    }
    leases.set(id, (leases.get(id) ?? 0) + 1);
    return {
      schema: schema(id),
      release() {
        const count = leases.get(id) ?? 0;
        if (count <= 1) {
          leases.delete(id);
        } else {
          leases.set(id, count - 1);
        }
      },
    };
  });
}
