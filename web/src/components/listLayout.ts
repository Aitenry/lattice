/**
 * List sizing conventions.
 *
 * Goal: **no scrollbars**. A page shows the rows that fit; paging (or a tab switch)
 * is the only overflow mechanism. The table body itself is never a scroll container.
 *
 * Division of labour:
 * - `.page-fill` / `.list-card` make the card fill the content area;
 * - `useFitRows` measures the `.table-fit` box and returns the row count;
 * - pages pass that count to the API and the pager, and never set `scroll={{ y }}`.
 */
export const LIST_ROW_HEIGHT = 52

/** Initial guess before the first measurement; `useFitRows` replaces it immediately. */
export const LIST_PAGE_SIZE = 8
