/**
 * The ETag of a catch-up read. `horizon` is the trim point of a read from the start. A trim or
 * compact changes the page from the start without moving `nextOffset`, so it must change the
 * ETag too. Other reads and a stream that was never trimmed keep the plain ETag.
 */
export function forCatchUp(
  pathname: string,
  startOffset: string,
  nextOffset: string,
  closed: boolean,
  horizon?: string,
): string {
  const horizonSuffix = horizon === undefined ? "" : `:h${horizon}`;
  const closedSuffix = closed ? ":c" : "";

  return `"${btoa(pathname)}:${startOffset}:${nextOffset}${horizonSuffix}${closedSuffix}"`;
}

/** The ETag of a `snapshot=materialized` response at offset `at`. */
export const forSnapshot = (pathname: string, at: string): string =>
  `"${btoa(pathname)}:snapshot:${at}"`;
