/** CSV files required for a historical dataset. */
export const DATASET_FILES = [
  'orders.csv',
  'bids.csv',
  'shifts.csv',
  'feed_snapshots.csv',
  'smart_notifications.csv',
  'zone_demand.csv',
  'zone_distances.csv',
] as const;

/** The name of a required CSV file. */
export type DatasetFile = (typeof DATASET_FILES)[number];
const FINAL_FILES: readonly DatasetFile[] = [
  'orders.csv', 'feed_snapshots.csv', 'smart_notifications.csv',
];

/** Accepts the full case dataset or the three files supplied for the final. */
export function validDatasetFiles(names: readonly string[]) {
  return [DATASET_FILES, FINAL_FILES].some(
    expected => expected.length === names.length &&
      expected.every(file => names.includes(file)),
  );
}

type DatasetState = 'uploading' | 'importing' | 'ready' | 'failed' | 'deleting';

interface DatasetFileProgress {
  size: number;
  modified: number;
  uploaded: number;
}

/** Dataset metadata shared by the upload API and browser. */
export interface Dataset {
  id: string;
  name: string;
  state: DatasetState;
  files: Record<DatasetFile, DatasetFileProgress>;
  message?: string;
}

/** Maximum size of a single upload request, in bytes. */
export const UPLOAD_CHUNK_BYTES = 16 * 1024 * 1024;
