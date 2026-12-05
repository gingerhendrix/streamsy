---
packages:
  "group:streamsy": minor
---

## `@streamsy/sync` fixes: one `linger`, failed entries, key rules

**Breaking change:** no type changes, but three behaviours change. A replica closes one `linger` earlier, `update` throws when a patch changes the key field, and an `entry` after a circuit failure gets a new entry.

| 0.18.0                                                                                                                             | Now                                                                                                                                                             |
| ---------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| After the last release, an entry waits `linger` to close, then its replica waits `linger` again before its follower stops          | The replica stops in the transition that closes its last entry. Under `Live.Query` it lives for `idleTimeToLive + linger`                                       |
| A new `entry` or `watch` for a query whose local circuit failed got the same entry and failed at once with the old failure         | It gets a new entry with a new key. The failed entry keeps its failure for the handles that hold it and closes, without `linger`, when the last one releases it |
| `tx.at(State, params).item.update(key, { id: "other" })` wrote a row whose key field disagreed with its key                        | It throws `TypeError`. A patch may repeat the same key                                                                                                          |
| `upsert` accepted `NaN` and `Infinity` key fields                                                                                  | They throw `TypeError`. A key field is a non-empty string or a finite number                                                                                    |
| A warm `Live.Query` wrote its current result to the cache twice                                                                    | It writes the current result once, then one element per commit                                                                                                  |
| `engine.settled` on `Sync.layerMemory` could return before a new entry had its first result                                        | It also waits until each open entry whose streams have caught up has a result or a failure                                                                      |
| `Table` ended a snapshot on any control other than `reset` and `snapshot-start`                                                    | Only `snapshot-end` ends a snapshot. An unknown control changes no rows                                                                                         |
| Optimistic and confirmed rows compared by `JSON.stringify`, so a row with the same fields in another key order counted as a change | Rows compare structurally and ignore key order                                                                                                                  |
| While a mutation waited, each replica kept every `txid` that arrived                                                               | A replica keeps a `txid` only while a pending mutation has no answer yet, or names that `txid` in its answer                                                    |

```ts
// 0.18.0: the patch moved the row's key field away from its key "n1".
optimistic: (tx, { notebook, id }) => tx.at(Notes, { notebook }).note.update(id, { id: "n2" });

// Now: move a row with delete and upsert. update throws TypeError for the patch above.
optimistic: (tx, { notebook, id }) => {
  const notes = tx.at(Notes, { notebook }).note;
  const row = notes.get(id);

  if (row !== undefined) {
    notes.delete(id);
    notes.upsert({ ...row, id: "n2" });
  }
};
```

A patch field set to `undefined` removes the field, as before. This is now documented, because `undefined` has no JSON form.

A test that waited `2 * linger` for a replica to stop can wait one `linger`. A test that read `entry.current` after `engine.settled` on `Sync.layerMemory` no longer needs a retry loop.

See [Sync engine](https://streamsy.dev/docs/sync/engine#engine-lifecycle-and-status).
