---
packages:
  "@streamsy/storage": patch
---

## Retry every busy SQLite error when a Bun host opens its file

`BunStorage.layer` and `BunStorage.layerProtocol` now retry the file open for every SQLite busy or locked error, such as `SQLITE_BUSY_RECOVERY`. Before, when two processes opened the same SQLite file at the same moment, one of them could fail at once with `StorageFault { operation: "migration.open", isRetryable: false }` and the message `database is locked`. The open now waits and retries with the `transactionRetryAttempts` and `transactionRetryDelayMs` options, like a plain `SQLITE_BUSY` error. You do not need to change your code.
