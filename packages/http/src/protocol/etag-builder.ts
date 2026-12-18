export function forCatchUp(
  pathname: string,
  startOffset: string,
  nextOffset: string,
  closed: boolean,
): string {
  const closedSuffix = closed ? ":c" : "";

  return `"${btoa(pathname)}:${startOffset}:${nextOffset}${closedSuffix}"`;
}

/** The ETag of a `snapshot=materialized` response at offset `at`. */
export const forSnapshot = (pathname: string, at: string): string =>
  `"${btoa(pathname)}:snapshot:${at}"`;
