export interface PaginationPage {
  /** Visible page number and stable link identity. */
  page: number;
  /** Native link destination. Required unless the Pagination reports pages through its page-change callback instead. */
  href?: string;
  /** Whether this page is currently viewed. */
  current?: boolean;
}

/** Where the Previous and Next controls of a Pagination lead. */
export interface PaginationSteps {
  /** The page currently viewed; the first listed page when none is marked current. */
  current: number;
  /** The page Previous leads to, or null on the first page. */
  previous: number | null;
  /** The page Next leads to, or null on the last page. */
  next: number | null;
}

/**
 * A contiguous window of at most `size` pages that holds the current page,
 * centred on it where the page count allows. A state-local pager (Data
 * `DataTable`) lists this window between its Previous and Next controls.
 */
export function paginationWindow(page: number, pageCount: number, size = 5): PaginationPage[] {
  const count = Math.max(1, Math.floor(pageCount));
  const span = Math.max(1, Math.min(count, Math.floor(size)));
  const current = Math.min(count, Math.max(1, Math.floor(page)));
  const first = Math.min(count - span + 1, Math.max(1, current - Math.floor((span - 1) / 2)));
  return Array.from({ length: span }, (_, index) => {
    const value = first + index;
    return value === current ? { page: value, current: true } : { page: value };
  });
}

/**
 * Identical validation for both native adapters: a Pagination that does not
 * report pages renders links, and a link without a destination is refused
 * loudly rather than rendered as a dead anchor.
 */
export function validatePagination(pages: readonly PaginationPage[], reportsPages: boolean): void {
  if (reportsPages) return;
  const missing = pages.find((item) => !item.href);
  if (missing) throw new Error(`Pagination page ${missing.page} needs an href, or the Pagination needs a page-change callback`);
}

/** The current page and the pages Previous and Next lead to. `pageCount` defaults to the highest listed page. */
export function paginationSteps(pages: readonly PaginationPage[], pageCount?: number): PaginationSteps {
  const listed = pages.map((item) => item.page);
  const current = pages.find((item) => item.current)?.page ?? listed[0] ?? 1;
  const last = pageCount ?? (listed.length ? Math.max(...listed) : current);
  return {
    current,
    previous: current > 1 ? current - 1 : null,
    next: current < last ? current + 1 : null,
  };
}

/** Semantic `rel` token for an adjacent pagination link (`prev` or `next`). */
export function paginationPageRel(
  page: number,
  steps: PaginationSteps,
): "prev" | "next" | undefined {
  if (steps.previous !== null && page === steps.previous) return "prev";
  if (steps.next !== null && page === steps.next) return "next";
  return undefined;
}

/** Resolves the Previous and Next anchor URLs for crawlable link pagination. */
export function paginationStepHrefs(
  pages: readonly PaginationPage[],
  steps: PaginationSteps,
  explicit?: { previousHref?: string; nextHref?: string },
): { previousHref?: string; nextHref?: string } {
  const byPage = new Map(pages.map((item) => [item.page, item.href]));
  return {
    previousHref: explicit?.previousHref ?? (steps.previous !== null ? byPage.get(steps.previous) : undefined),
    nextHref: explicit?.nextHref ?? (steps.next !== null ? byPage.get(steps.next) : undefined),
  };
}
