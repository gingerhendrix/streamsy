---
packages:
  "@streamsy/storage": patch
  "@streamsy/projection": patch
---

## Send fewer SQL statements for each write

SQL storage now inserts the messages of an append or a create with initial data in one statement for every 25 messages, where it sent one statement per message. Inside the write transaction it reads each stream record once, where it read it twice. A `Commit.transaction` unit loads its checkpoint once inside its transaction, where it loaded it twice. On Postgres an append of one message drops from 8 statements to 7, an append of 5 messages from 12 to 7, and a projection unit with one output message from 21 to 18.

Each statement is one round trip to Postgres or MySQL, so writes finish sooner and hold their row locks for less time. Errors keep their `StorageFault` operations, such as `mutate.append-message`.
