import { useCallback, useLayoutEffect, useState } from 'react'
import { LIST_PAGE_SIZE, LIST_ROW_HEIGHT } from './listLayout'

/**
 * Rows that fit the space a table actually has.
 *
 * The console is a one-screen shell: a page must never scroll. Instead of giving the
 * table a scrollbar and hoping the viewport is tall enough, measure the box the table
 * lives in and show only the rows that fit. Paging (or the page's own tab switch) is the
 * overflow mechanism; the table itself never scrolls.
 *
 * Layout contract:
 * - the caller puts `ref` on a `.table-fit` element that is `flex:1; min-height:0`;
 * - the table has no `scroll` prop, so antd renders a normal table;
 * - `chrome` is the space above the first row and below the last one that the table
 *   itself draws (header + pager + a small safety margin), not the card padding.
 *
 * The ref is a callback, so a table mounted later (inactive tab, conditional section)
 * starts measuring as soon as its node exists.
 */
export const TABLE_HEADER_HEIGHT = 42
export const TABLE_PAGER_HEIGHT = 42
export const TABLE_CHROME = TABLE_HEADER_HEIGHT + TABLE_PAGER_HEIGHT + 4

export function useFitRows(options?: {
  /** Row height used by `.list-card` (52px). */
  rowHeight?: number
  /** Fixed chrome around the rows. Pass header height only when the table has no pager. */
  chrome?: number
  min?: number
  max?: number
}): { ref: (node: HTMLDivElement | null) => void; pageSize: number } {
  const rowHeight = options?.rowHeight ?? LIST_ROW_HEIGHT
  const chrome = options?.chrome ?? TABLE_CHROME
  const min = options?.min ?? 3
  const max = options?.max ?? 50

  const [node, setNode] = useState<HTMLDivElement | null>(null)
  const ref = useCallback((next: HTMLDivElement | null) => setNode(next), [])
  const [pageSize, setPageSize] = useState(LIST_PAGE_SIZE)

  useLayoutEffect(() => {
    if (!node) return

    const measure = () => {
      const available = node.clientHeight - chrome
      if (available < rowHeight * min) return
      const next = Math.max(min, Math.min(max, Math.floor(available / rowHeight)))
      setPageSize((previous) => (previous === next ? previous : next))
    }

    measure()
    const observer = new ResizeObserver(measure)
    observer.observe(node)
    window.addEventListener('resize', measure)
    return () => {
      observer.disconnect()
      window.removeEventListener('resize', measure)
    }
  }, [chrome, max, min, node, rowHeight])

  return { ref, pageSize }
}
