---
packages:
  "@streamsy/storage": patch
---

## Send fewer SQL statements for each write

SQL storage now inserts the messages of an append or a create with initial data in one statement for every 25 messages, where it sent one statement per message. On Postgres an append of 5 messages drops from 12 statements to 8, and an append of 60 messages from 67 to 10.

Each statement is one round trip to Postgres or MySQL, so writes of several messages finish sooner and hold their row locks for less time. Errors keep their `StorageFault` operations, such as `mutate.append-message`.
