---
packages:
  "@streamsy/storage": patch
---

## `BunStorage` refuses a SQLite URI filename

`BunStorage.layer` and `BunStorage.layerProtocol` accepted a `client.filename` such as `file:data/shop.sqlite?cache=shared`. The file preparation step read it as a path, so it created a literal `file:` folder and prepared a file there, while the client opened the URI as a different database. A filename that starts with `file:` now fails the build with a non-retryable `StorageFault` with operation `migration.open`, before any folder or file is created. Pass a file path or `":memory:"` instead.
