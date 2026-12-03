---
subject: Fewer SQL round trips for writes
packages:
  "@streamsy/storage": patch
---

## Send fewer SQL statements for each write

SQL storage now inserts messages for an append or a create with initial data in chunks of 25 rows per statement instead of one statement per message. On Postgres, a 5-message append drops from 12 statements to 8, and a 60-message append drops from 67 to 10.

Fewer statements mean fewer round trips to Postgres or MySQL, so multi-message writes finish sooner and hold row locks for less time. Errors keep their `StorageFault` operations, such as `mutate.append-message` and `mutate.create-message`.
