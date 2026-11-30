export const datasetFiles = [
  'orders.csv', 'bids.csv', 'shifts.csv', 'feed_snapshots.csv',
  'smart_notifications.csv', 'zone_demand.csv', 'zone_distances.csv',
] as const

export type DatasetFile = typeof datasetFiles[number]
export type DatasetState = 'uploading' | 'importing' | 'ready' | 'failed' | 'deleting'

export interface Dataset {
  id: string
  name: string
  state: DatasetState
  files: Record<DatasetFile, { size: number; modified: number; uploaded: number }>
  message?: string
}

export const uploadChunkBytes = 16 * 1024 * 1024
