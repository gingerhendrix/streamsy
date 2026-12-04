/** The `code` and `errno` that `bun:sqlite` puts on a `SQLiteError`. */
export interface SqliteErrorCode {
  readonly code?: string | undefined;
  readonly errno?: number | undefined;
}

const SQLITE_BUSY = 5;

const SQLITE_LOCKED = 6;

/**
 * Whether a SQLite error means another connection holds the file, so a later
 * attempt can succeed. `bun:sqlite` reports extended result codes, such as
 * `SQLITE_BUSY_RECOVERY` (261) when two processes open a WAL file at once.
 * The low byte of an extended code is its primary code.
 */
export const isSqliteBusy = ({ code, errno }: SqliteErrorCode): boolean => {
  const primary = errno === undefined ? undefined : errno & 0xff;

  return (
    primary === SQLITE_BUSY ||
    primary === SQLITE_LOCKED ||
    code === "SQLITE_BUSY" ||
    code === "SQLITE_LOCKED" ||
    (code?.startsWith("SQLITE_BUSY_") ?? false) ||
    (code?.startsWith("SQLITE_LOCKED_") ?? false)
  );
};
