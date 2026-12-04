import type { DataBackupDataset } from '@/api/types'

/**
 * Backup catalog display helpers shared by the catalog page and the account detail.
 *
 * A backup row is metadata only (dataset ids, counts, sizes, device, time); these helpers
 * format that manifest summary for compact table cells and must never invent content.
 */

/** Shorten a long opaque id in the middle, keeping both ends recognisable. */
export function truncateMiddle(value: string, head = 8, tail = 6): string {
  if (value.length <= head + tail + 1) return value
  return `${value.slice(0, head)}…${value.slice(-tail)}`
}

/**
 * Compact manifest summary for a table cell: the first two datasets with their entity
 * counts, then a `+N` marker. The full list belongs in a tooltip or the detail drawer;
 * dataset names are identifiers and should render monospace.
 */
export function datasetSummary(datasets: DataBackupDataset[]): string {
  const shown = datasets.slice(0, 2).map((d) => `${d.dataset} ×${d.entities.toLocaleString()}`)
  const extra = datasets.length - shown.length
  return extra > 0 ? `${shown.join(', ')} +${extra}` : shown.join(', ')
}
