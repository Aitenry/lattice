import { useCallback, useLayoutEffect, useState } from 'react'

/**
 * Cards that fit the box they live in.
 *
 * The plugin hub is a responsive card grid, not a table: the number of cards that fit
 * depends on the container width (how many columns auto-fill produced) and on the
 * measured card height. The page then paginates by that count, so `.hub-scroll` never
 * needs a scrollbar.
 *
 * The ref must sit on the element whose clientHeight is the available grid area (the
 * `.hub-scroll` box, not the card). A callback ref lets the active view measure when it
 * mounts (catalog and "my plugins" are different nodes).
 */
export function useFitCards(options?: {
  gap?: number
  maxRows?: number
}): { ref: (node: HTMLDivElement | null) => void; pageSize: number } {
  const gap = options?.gap ?? 14
  const maxRows = options?.maxRows ?? 5

  const [node, setNode] = useState<HTMLDivElement | null>(null)
  const ref = useCallback((next: HTMLDivElement | null) => setNode(next), [])
  const [pageSize, setPageSize] = useState(4)

  useLayoutEffect(() => {
    if (!node) return

    let raf = 0
    const measure = () => {
      const grid = node.querySelector('.hub-grid')
      if (!grid) return
      const columns = getComputedStyle(grid).gridTemplateColumns.split(' ').filter(Boolean).length || 1
      const firstCard = grid.firstElementChild?.getBoundingClientRect().height ?? 240
      const available = node.clientHeight
      const rows = Math.max(1, Math.min(maxRows, Math.floor((available + gap) / (firstCard + gap))))
      const next = Math.max(1, columns * rows)
      setPageSize((previous) => (previous === next ? previous : next))
    }

    const schedule = () => {
      cancelAnimationFrame(raf)
      raf = requestAnimationFrame(measure)
    }

    measure()
    const observer = new ResizeObserver(schedule)
    observer.observe(node)
    const mutations = new MutationObserver(schedule)
    mutations.observe(node, { childList: true, subtree: true })
    return () => {
      cancelAnimationFrame(raf)
      observer.disconnect()
      mutations.disconnect()
    }
  }, [gap, maxRows, node])

  return { ref, pageSize }
}
