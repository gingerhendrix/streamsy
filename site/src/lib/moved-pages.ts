/** Build a Map from entries and throw on any duplicate key so no redirect is silently dropped. */
export const uniqueMap = (
  name: string,
  entries: ReadonlyArray<readonly [string, string]>,
): Map<string, string> => {
  const map = new Map<string, string>();

  for (const [key, value] of entries) {
    if (map.has(key)) throw new Error(`Duplicate ${name} key: ${key}`);
    map.set(key, value);
  }

  return map;
};

/**
 * Docs pages that moved: the old slug path under `/docs`, and the slug path of the page
 * that replaced it. The docs route answers an old path with a 308 redirect, and
 * `check:links` checks each entry.
 */
export const movedPageEntries: ReadonlyArray<readonly [string, string]> = [
  ["demos", "examples"],
  ["demos/memory-server", "examples/memory-server"],
  ["demos/todo", "examples/todo"],
  ["demos/hackernews-newest-stream", "examples/hackernews-newest-stream"],
  ["demos/issue-tracker", "examples/issue-tracker"],
  ["demos/issue-tracker/event-sourced", "examples/issue-tracker/event-sourced"],
  ["demos/issue-tracker/foldkit", "examples/issue-tracker/foldkit"],
  ["demos/fold-agent", "examples/fold-agent"],
  ["demos/hex-board", "examples/hex-board"],
  ["demos/bugsy", "examples/bugsy"],
  ["demos/folder-sync", "examples/folder-sync"],
  ["demos/issue-tracker-demo", "examples/issue-tracker"],
  ["demos/issue-tracker-event-sourced", "examples/issue-tracker/event-sourced"],
  ["demos/issue-tracker-projection", "examples/bugsy"],
  ["user/durable-state", "streams/durable-state"],
  ["http", "servers"],
  ["http/fetch", "servers/remote"],
  ["http/routes", "servers/http"],
  ["http/serve", "servers/http"],
  ["http/remote", "servers/remote"],
  ["hosting", "storage"],
  ["hosting/bun", "servers/process"],
  ["hosting/cloudflare", "servers/cloudflare"],
  ["hosting/host-contract", "servers/process"],
  ["hosting/storage-adapter", "storage/adapter"],
  ["tutorial", "examples"],
  // The outbox and action pages were removed in Y10; the effects guide replaces them.
  ["outbox", "projections/effects"],
  ["projections/actions", "projections/effects"],
  ["reference/outbox/outbox", "projections/effects"],
  ["reference/outbox/sql", "projections/effects"],
  ["reference/outbox/memory", "projections/effects"],
  ["reference/outbox/errors", "projections/effects"],
  ["reference/serve/action", "projections/effects"],
  ["reference/serve/action-outbox", "projections/effects"],
  ["reference/serve/action-runtime", "projections/effects"],
  ["reference/serve/action-sql", "projections/effects"],
  ["reference/serve/action-errors", "projections/effects"],
  ["views/reference", "reference/views"],
  ["views/live", "sync/live"],
  ["views/sqlite", "storage/sqlite"],
  ["views/postgres", "storage/postgres"],
  ["views/mysql", "storage/mysql"],
  ["views/memory", "storage/memory"],
  // Wake streams became frontier streams in 0.16.0.
  ["streams/wake", "streams/frontier"],
  ["reference/core/wake", "reference/core/frontier"],
  ["projections/accepted", "projections/frontier"],
  // 0.18.0 split @streamsy/serve into @streamsy/http, @streamsy/cloudflare and @streamsy/alchemy.
  ["servers/protocol", "servers/http"],
  ["servers/serve", "servers/http"],
  ["reference/serve/serve", "reference/http/http"],
  ["reference/serve/serve-errors", "reference/http/http"],
  ["reference/serve/contract", "reference/http/http"],
  ["reference/serve/bun", "reference/http/bun"],
  ["reference/serve/node", "reference/http/node"],
  ["reference/serve/deno", "reference/http/deno"],
  ["reference/serve/cloudflare", "reference/cloudflare"],
  ["reference/serve/alchemy", "reference/alchemy/cloudflare"],
  ["reference/core/http", "reference/http/protocol"],
  ["reference/core/remote-streams", "reference/http/remote-streams"],
  // Commit namespace removed in 0.18; transaction and cleanup moved to constructors.
  ["reference/projection/commit", "reference/projection/constructors"],
  // projections/commits renamed to projections/guarantees in 0.18.
  ["projections/commits", "projections/guarantees"],
];

export const movedPages = uniqueMap("movedPages", movedPageEntries);

/**
 * Sections that moved to another page or another heading when their page moved. A browser
 * keeps the fragment of a link across the 308 redirect of a moved page, so an old link
 * such as `/docs/hosting/bun#sqlite-storage` arrives at `/docs/servers/process#sqlite-storage`.
 * The key is that arrival, as a slug path and a fragment. The value is the section that
 * holds the content now. The docs page replaces the URL with the value on load, because
 * a server never sees a fragment. `check:links` checks that no key is an id of its page,
 * and that each value exists.
 */
export const movedSectionEntries: ReadonlyArray<readonly [string, string]> = [
  // http/serve, then servers/serve
  ["servers/http#long-running-hosts", "servers/process#clean-shutdown"],
  // servers/protocol and servers/serve merged into servers/http in 0.18.0
  ["servers/http#browser-clients-and-cors", "servers/http#browsers-and-cors"],
  // http/remote
  ["servers/remote#limits", "servers/remote#projections"],
  // hosting
  ["storage#commit-with-your-own-tables", "storage/sqlite#commit-with-your-own-tables"],
  ["storage#protocol-tier", "storage/adapter#protocol-tier"],
  ["storage#memory", "storage/memory#stream-storage"],
  // hosting/bun and hosting/host-contract
  ["servers/process#sqlite-storage", "storage/sqlite#bun"],
  ["servers/process#several-processes", "storage/sqlite#several-processes"],
  ["servers/process#projection-services", "storage/sqlite#projections-state-tables-and-views"],
  ["servers/process#shared-parts", "servers/process#listener"],
  ["servers/process#sqlite-on-node-and-deno", "storage/sqlite#sqlite-on-node-and-deno"],
  // hosting/cloudflare
  ["servers/cloudflare#wakeups", "servers/cloudflare/alarms#deadlines"],
  ["servers/cloudflare#projections", "servers/cloudflare/alarms#projections"],
  ["servers/cloudflare#streams-on-other-objects", "servers/cloudflare/objects#owner-and-caller"],
  [
    "servers/cloudflare#projection-services",
    "storage/durable-objects#projections-state-tables-and-views",
  ],
  // views/declare-and-run and moved views hosts
  ["views/declare-and-run#build-relations", "views/relations#start-from-a-state-collection"],
  ["views/declare-and-run#migrate-tables", "storage/sqlite#migrations"],
  [
    "views/declare-and-run#run-on-bun-sqlite",
    "storage/sqlite#bun-host-with-views-and-state-tables",
  ],
  [
    "views/declare-and-run#run-on-a-durable-object",
    "storage/durable-objects#projections-state-tables-and-views",
  ],
  ["views/declare-and-run#upgrade-an-existing-circuit-host", "storage/sqlite#transaction-context"],
  [
    "views/declare-and-run#publish-frontier-rows",
    "views/routing-and-frontiers#publish-frontier-rows",
  ],
  ["views/declare-and-run#route-output-rows", "views/routing-and-frontiers#route-output-rows"],
  ["views/relations#pure-functions-with-viewfn", "views/expressions#pure-functions-with-viewfn"],
  [
    "views/relations#binding-parameter-expressions",
    "views/expressions#binding-parameter-expressions",
  ],
  ["views/relations#typed-expressions", "views/expressions#expression-operations"],
  ["storage/sqlite#durable-objects", "storage/durable-objects#connect-with-durableobjectstorage"],
  ["storage/sqlite#migrate-tables", "storage/sqlite#migrations"],
  ["storage/postgres#migration-and-stored-state", "storage/postgres#migrations-and-stored-state"],
  ["storage/postgres#keys-and-identifiers", "storage/postgres#views-key-and-identifier-limits"],
  ["storage/mysql#migration-and-stored-state", "storage/mysql#migrations-and-stored-state"],
  ["storage/mysql#keys-and-identifiers", "storage/mysql#views-key-and-identifier-limits"],
  // StorageOwner (0.17)
  ["reference/core/storage#storage", "reference/core/storage#storageowner"],
  ["reference/core/storage#commitboundary", "reference/core/storage#storageowner"],
  ["reference/core/storage#commitboundaryapi", "reference/core/storage#storageownerapi"],
  [
    "reference/storage/sql-storage#sqlstorageclientlayer",
    "reference/storage/sql-storage#sqlstoragelayer",
  ],
  ["storage/adapter#commit-boundary", "storage/adapter#storage-owner"],
  // reference/projection/commit moved to reference/projection/constructors
  ["reference/projection/constructors#services", "reference/projection/constructors#transaction"],
  ["reference/projection/constructors#commits", "reference/projection/constructors#transaction"],
  [
    "reference/projection/constructors#commitcheckpoint",
    "reference/projection/constructors#projectionfold",
  ],
  [
    "reference/projection/constructors#committransaction",
    "reference/projection/constructors#transaction",
  ],
  [
    "reference/projection/constructors#committransactionwithcleanup",
    "reference/projection/constructors#cleanup",
  ],
  [
    "reference/projection/constructors#commitproducer",
    "reference/projection/constructors#projectionemit",
  ],
  [
    "reference/projection/constructors#commitatleastonce",
    "reference/projection/constructors#projectionprocess",
  ],
  [
    "reference/projection/constructors#commitmake",
    "reference/projection/checkpoint-store#fromstore",
  ],
  [
    "reference/projection/constructors#commitwithcompensation",
    "reference/projection/constructors#projectionprocess",
  ],
  [
    "reference/projection/constructors#the-commit-type",
    "reference/projection/constructors#transaction",
  ],
  [
    "reference/projection/constructors#commitcommit",
    "reference/projection/constructors#transaction",
  ],
  [
    "reference/projection/constructors#committransactioncommit",
    "reference/projection/constructors#transaction",
  ],
  [
    "reference/projection/constructors#commitpending",
    "reference/projection/constructors#transaction",
  ],
  [
    "reference/projection/constructors#commitvariance",
    "reference/projection/constructors#transaction",
  ],
  [
    "reference/projection/constructors#committypeid",
    "reference/projection/constructors#transaction",
  ],
  [
    "reference/projection/constructors#results",
    "reference/projection/constructors#types-with-no-exported-name",
  ],
  [
    "reference/projection/constructors#handlerfailed",
    "reference/projection/constructors#types-with-no-exported-name",
  ],
  [
    "reference/projection/constructors#folded",
    "reference/projection/constructors#types-with-no-exported-name",
  ],
  [
    "reference/projection/constructors#emitted",
    "reference/projection/constructors#types-with-no-exported-name",
  ],
  [
    "reference/projection/constructors#accumulated",
    "reference/projection/constructors#types-with-no-exported-name",
  ],
  [
    "reference/projection/constructors#outputbatch",
    "reference/projection/constructors#types-with-no-exported-name",
  ],
  [
    "reference/projection/state-table#statetablebackend",
    "reference/projection/state-table#row-storage",
  ],
  ["reference/views#viewbackend", "reference/views#operator-storage"],
  // reference/core/wake
  ["reference/core/frontier#streamsywake", "reference/core/frontier#frontierstream"],
  ["reference/core/frontier#streamsyfollowwake", "reference/core/frontier#frontierfollow"],
  ["reference/core/frontier#streamsyawaitwake", "reference/core/frontier#frontierawait"],
  ["reference/core/frontier#streamsywakeactions", "reference/core/frontier#frontieractions"],
  [
    "reference/core/frontier#streamsywakecollections",
    "reference/core/frontier#frontiercollections",
  ],
  [
    "reference/core/frontier#streamsywakecollections-1",
    "reference/core/frontier#frontiercollections-1",
  ],
  ["reference/core/frontier#streamsywakeevent", "reference/core/frontier#frontierevent"],
  ["reference/core/frontier#streamsywakemessage", "reference/core/frontier#frontiermessage"],
  ["reference/core/frontier#streamsywakeitem", "reference/core/frontier#frontieritem"],
  ["reference/core/frontier#streamsywakebatch", "reference/core/frontier#frontierbatch"],
  [
    "reference/core/frontier#streamsyfollowwakeoptions",
    "reference/core/frontier#frontierfollowoptions",
  ],
  [
    "reference/core/frontier#streamsywakeactionsoptions",
    "reference/core/frontier#frontieractionsoptions",
  ],
  ["reference/core/frontier#streamsywakeactions-1", "reference/core/frontier#frontieractions-1"],
  // Headings that named wake streams
  [
    "examples/folder-sync#streams-and-wake-projection",
    "examples/folder-sync#streams-and-frontier-projection",
  ],
  [
    "examples/folder-sync#wake-driven-fts5-search-across-hosts",
    "examples/folder-sync#frontier-driven-fts5-search-across-hosts",
  ],
  [
    "examples/command-stream#commands-wakes-and-receipts",
    "examples/command-stream#commands-frontiers-and-receipts",
  ],
  ["sync/engine#engine-lifecycle-status-and-limits", "sync/engine#engine-lifecycle-and-status"],
  ["sync/tanstack-db#runnable-examples", "sync/tanstack-db#next-steps"],
  [
    "servers/cloudflare/alarms#wake-streams-and-alarms",
    "servers/cloudflare/alarms#frontier-streams-and-alarms",
  ],
  ["streams/declare#wake-streams", "streams/declare#frontier-streams"],
  // Projection.wake became Projection.frontier
  [
    "reference/projection/constructors#projectionwake",
    "reference/projection/constructors#projectionfrontier",
  ],
  // StreamAddress State members moved to DurableState in 0.17.0.
  ["reference/core/stream-address#collections", "reference/core/durable-state#collections"],
  [
    "reference/core/stream-address#changes-and-controls",
    "reference/core/durable-state#events-and-controls",
  ],
  [
    "reference/core/stream-address#streamaddressreset",
    "reference/core/durable-state#durablestatereset",
  ],
  [
    "reference/core/stream-address#streamaddresssnapshotstart",
    "reference/core/durable-state#durablestatesnapshotstart",
  ],
  [
    "reference/core/stream-address#streamaddresssnapshotend",
    "reference/core/durable-state#durablestatesnapshotend",
  ],
  [
    "reference/core/stream-address#streamaddressiscontrol",
    "reference/core/durable-state#durablestateiscontrol",
  ],
  [
    "reference/core/stream-address#streamaddressischange",
    "reference/core/durable-state#durablestateischange",
  ],
  [
    "reference/core/stream-address#streamaddressisupsert",
    "reference/core/durable-state#durablestateisupsert",
  ],
  [
    "reference/core/stream-address#streamaddressstatechange",
    "reference/core/durable-state#durablestatechangecodec",
  ],
  [
    "reference/core/stream-address#streamaddressstatecontrol",
    "reference/core/durable-state#durablestatecontrolcodec",
  ],
  [
    "reference/core/stream-address#streamaddressstateupsert",
    "reference/core/durable-state#durablestateupsertevent",
  ],
  [
    "reference/core/stream-address#streamaddressstatedelete",
    "reference/core/durable-state#durablestatedeleteevent",
  ],
  [
    "reference/core/stream-address#streamaddressstatechange-1",
    "reference/core/durable-state#durablestatechangeevent",
  ],
  [
    "reference/core/stream-address#streamaddressstatecontrol-1",
    "reference/core/durable-state#durablestatecontrol",
  ],
  [
    "reference/core/stream-address#streamaddressstatecontrolname",
    "reference/core/durable-state#durablestatecontrolname",
  ],
  [
    "reference/core/stream-address#streamaddressstateevent",
    "reference/core/durable-state#durablestateevent",
  ],
  [
    "reference/core/stream-address#streamaddressstateheaders",
    "reference/core/durable-state#durablestateeventheaders",
  ],
  [
    "reference/core/stream-address#streamaddressstatekey",
    "reference/core/durable-state#durablestatekey",
  ],
  [
    "reference/core/stream-address#streamaddresscollection",
    "reference/core/durable-state#durablestatecollection",
  ],
  [
    "reference/core/stream-address#streamaddresscollections",
    "reference/core/durable-state#durablestatecollections",
  ],
  [
    "reference/core/stream-address#streamaddressvalidcollections",
    "reference/core/durable-state#durablestatevalidcollections",
  ],
  [
    "reference/core/stream-address#streamaddresscollectionschange",
    "reference/core/durable-state#durablestatecollectionschange",
  ],
  [
    "reference/core/stream-address#streamaddresscollectionsevent",
    "reference/core/durable-state#durablestatecollectionsevent",
  ],
  [
    "reference/core/stream-address#streamaddresscollectionsencodedchange",
    "reference/core/durable-state#durablestatecollectionsencodedchange",
  ],
  [
    "reference/core/stream-address#streamaddresscollectionsencodedevent",
    "reference/core/durable-state#durablestatecollectionsencodedevent",
  ],
  [
    "reference/core/stream-address#streamaddresscollectionsdecodingservices",
    "reference/core/durable-state#durablestatecollectionsdecodingservices",
  ],
  [
    "reference/core/stream-address#streamaddresscollectionsencodingservices",
    "reference/core/durable-state#durablestatecollectionsencodingservices",
  ],
  // projections/run split into run, attach, and registry
  ["projections/run#attach", "projections/attach#attach-to-local-commits"],
  ["projections/run#trigger-streams", "projections/attach#trigger-streams"],
  ["projections/run#observe-attached-runners", "projections/registry#observe-attached-runners"],
  [
    "projections/run#registry-on-a-durable-object",
    "projections/registry#registry-on-a-durable-object",
  ],
  ["projections/run#one-writer", "projections/checkpoints#one-writer"],
  ["projections/define#next", "projections/define#next-steps"],
  ["projections/state#serve-a-value", "projections/state#read"],
  ["projections#choose-a-commit", "projections/overview#write-paths"],
  [
    "projections#choose-the-right-derivation-tool",
    "projections/overview#choose-the-right-derivation-tool",
  ],
  ["projections#how-a-projection-runs", "projections/overview#how-a-projection-runs"],
  ["projections#choose-a-constructor", "projections/overview#choose-a-constructor"],
  ["projections#write-paths", "projections/overview#write-paths"],
  ["projections#example", "projections/overview#example"],
  [
    "projections#fact-streams-and-state-streams",
    "projections/overview#fact-streams-and-state-streams",
  ],
  [
    "examples/issue-tracker/event-sourced#projecting-into-workspaces-with-committransaction",
    "examples/issue-tracker/event-sourced#projecting-into-workspaces-with-transaction-true",
  ],
  ["projections/guarantees#workflow-comparison", "projections/guarantees#guarantees"],
  ["projections/guarantees#what-a-commit-does", "projections/guarantees#guarantees"],
  ["projections/guarantees#fit-table", "projections/guarantees#guarantees"],
  ["projections/guarantees#checkpoint", "projections/guarantees#compare-and-set"],
  ["projections/guarantees#atleastonce", "projections/guarantees#at-least-once-process"],
  ["projections/guarantees#compensation", "projections/guarantees#at-least-once-process"],
  ["projections/guarantees#custom-commits", "projections/guarantees#custom-checkpoint-storage"],
  ["projections/outputs#producer-positions", "projections/guarantees#producer"],
  ["projections/outputs#transaction-outputs", "projections/guarantees#transaction"],
  ["projections/outputs#serve-outputs", "projections/outputs#next-steps"],
  ["projections/checkpoints#generations", "projections/rebuild#generations"],
  ["projections/checkpoints#retire-a-generation", "projections/rebuild#retire-a-generation"],
  [
    "projections/checkpoints#migrate-a-declaration-that-set-version",
    "projections/checkpoints#upgrading-from-013",
  ],
  ["projections/rebuild#retire-the-old-generation", "projections/rebuild#retire-a-generation"],
  [
    "projections/state-table#rebuild-and-reset",
    "projections/state-table-operations#operator-steps",
  ],
  [
    "projections/state-table#postgres-and-mysql",
    "projections/state-table-operations#supported-hosts",
  ],
  ["projections/state-table#memory-hosts", "projections/state-table-operations#supported-hosts"],
  [
    "projections/state-table#example-an-issue-tracker",
    "projections/state-table#keep-the-table-current",
  ],
  ["projections/fold-by-key#attach-folds-durably", "projections/attach#durability-and-backoff"],
  [
    "projections/fold-by-key#publish-frontier-rows-from-a-fold",
    "projections/fold-by-key#publish-frontier-rows-with-statetableunit",
  ],
  ["projections/fold-by-key#identity", "projections/state-table-operations#fold-identity"],
  [
    "projections/state-table-operations#wrong-orders",
    "projections/state-table-operations#why-the-order-matters",
  ],
  ["projections/command-streams#verify-idempotency", "examples/command-stream#run-it"],
  [
    "projections/command-streams#requests-and-receipts",
    "projections/command-streams#requests-worker-and-receipts",
  ],
  ["projections/frontier#publish-to-the-outputs", "projections/outputs#frontier-rows"],
  ["projections/frontier#declare", "projections/frontier#declare-a-frontier-stream"],
  ["projections/frontier#commits", "projections/frontier#declare-a-frontier-stream"],
  ["projections/frontier#runners-and-tables", "projections/frontier#declare-a-frontier-stream"],
  ["projections/frontier#addresses", "projections/frontier#declare-a-frontier-stream"],
  // streams/ readability rewrite
  ["streams#pick-a-guide", "streams#next-steps"],
  ["streams#kinds-of-stream", "streams/declare#factories"],
  ["streams/create#over-http", "reference/http/protocol#create-fork-and-remove"],
  ["streams/read#over-http", "reference/http/protocol#read"],
  ["streams/read#catch-up-reads", "reference/http/protocol#catch-up-reads"],
  ["streams/read#long-poll", "reference/http/protocol#long-poll"],
  ["streams/read#sse", "reference/http/protocol#sse"],
  ["streams/read#status-codes", "reference/http/protocol#status-codes"],
  ["streams/write#over-http", "reference/http/protocol#append"],
  ["streams/durable-state#serve-and-project", "streams/durable-state#next-steps"],
  // Projection.read became Projection.saved in 0.18
  ["reference/projection/runners#projectionread", "reference/projection/runners#projectionsaved"],
  // servers/ and overview readability rewrite
  ["#where-next", "#next-steps"],
  ["servers#pick-a-guide", "servers#next-steps"],
  ["servers/process#timeouts", "servers/process#timeouts-and-host-limits"],
  ["servers/process#hosts", "servers/process#timeouts-and-host-limits"],
  // The frontier members of Streamsy moved to the Frontier namespace
  [
    "reference/core/frontier#streamsyfrontierstreamcollections-1",
    "reference/core/frontier#frontiercollections-1",
  ],
  [
    "reference/core/frontier#streamsyfrontierstreamcollections",
    "reference/core/frontier#frontiercollections",
  ],
  ["reference/core/frontier#streamsyfrontierstream", "reference/core/frontier#frontierstream"],
  [
    "reference/core/frontier#streamsyfollowfrontieroptions",
    "reference/core/frontier#frontierfollowoptions",
  ],
  ["reference/core/frontier#streamsyfollowfrontier", "reference/core/frontier#frontierfollow"],
  ["reference/core/frontier#streamsyawaitfrontier", "reference/core/frontier#frontierawait"],
  [
    "reference/core/frontier#streamsyfrontieractionsoptions",
    "reference/core/frontier#frontieractionsoptions",
  ],
  [
    "reference/core/frontier#streamsyfrontieractions-1",
    "reference/core/frontier#frontieractions-1",
  ],
  ["reference/core/frontier#streamsyfrontieractions", "reference/core/frontier#frontieractions"],
  ["reference/core/frontier#streamsyfrontierevent", "reference/core/frontier#frontierevent"],
  ["reference/core/frontier#streamsyfrontiermessage", "reference/core/frontier#frontiermessage"],
  ["reference/core/frontier#streamsyfrontieritem", "reference/core/frontier#frontieritem"],
  ["reference/core/frontier#streamsyfrontierbatch", "reference/core/frontier#frontierbatch"],
  [
    "reference/core/streamsy#streamsyfrontier-and-streamsyfrontier",
    "reference/core/frontier#frontierrow-and-frontiercollection",
  ],
  [
    "reference/core/streamsy#streamsytoken-and-streamsytoken",
    "reference/core/frontier#frontiertoken-and-frontiertoken",
  ],
  // Headings of 0.18.0 and 0.19.0 that were renamed or moved later
  [
    "examples/folder-sync#versioned-writes-with-projectiondecide",
    "examples/folder-sync#versioned-writes-with-statetable-and-projectiondecide",
  ],
  ["reference/cloudflare#cloudflarerule", "reference/cloudflare#cloudflareplacement"],
  ["reference/core/ids-and-offsets#compare", "reference/core/ids-and-offsets#offsetcompare"],
  ["reference/projection/units#inputoffset", "reference/core/ids-and-offsets#inputoffset"],
  [
    "reference/sync#syncquery-syncresult-and-syncentryhandle",
    "reference/sync#syncquery-syncquery-syncresult-and-syncentryhandle",
  ],
  [
    "reference/sync#synctoken-synctoken-synctxid-and-syncconfirmation",
    "reference/sync#synctxid-and-syncconfirmation",
  ],
  [
    "reference/sync#syncstatus-synccommit-and-syncfailure",
    "reference/sync#syncstatus-syncfailurerecord-and-synccommit",
  ],
  [
    "reference/sync#synclayermemory-streamsysynctesting",
    "reference/sync#synclayermemory-syncmemoryhost-and-syncsettled-streamsysynctesting",
  ],
  // 0.17 @streamsy/serve sections that @streamsy/http replaced in 0.18.0
  ["reference/http/http#servemount", "reference/http/http#httpmount"],
  ["reference/http/http#serveroute", "reference/http/http#httpget"],
  ["reference/http/http#serveparams", "reference/http/http#httpparams"],
  ["reference/http/http#servestream", "reference/http/http#httpread"],
  ["reference/http/http#servestate", "reference/http/http#httpread"],
  ["reference/http/http#servevalue", "reference/http/http#httpvalue"],
  ["reference/http/http#servelayer", "reference/http/http#httpserve"],
  ["reference/http/http#serveteardown", "reference/http/http#httpteardown"],
  ["reference/http/http#servereadoptions", "reference/http/http#httpreadoptions"],
  ["reference/http/http#servevalueoptions", "reference/http/http#httpvalueoptions"],
  ["reference/http/http#servelayeroptions", "reference/http/http#httpserveoptions"],
  ["reference/http/http#serveinvalidparams", "reference/http/http#httpinvalidparams"],
  ["reference/http/http#canonicalvalue", "reference/http/http#httpvalue"],
  ["reference/http/deno#denonodesqlitecompat", "reference/http/deno#nodesqlitecompat"],
];

export const movedSections = uniqueMap("movedSections", movedSectionEntries);

/** The section that replaced `fragment` on the page at `slug`, as a slug path and a fragment. */
export const movedSection = (
  slug: string,
  fragment: string,
): { readonly slug: string; readonly hash: string } | undefined => {
  const target = movedSections.get(`${slug}#${fragment}`);

  if (target === undefined) return undefined;
  const [page = "", hash = ""] = target.split("#");

  return { slug: page, hash };
};

/**
 * The decoded fragment of a URL hash such as `location.hash`, without its `#`. A hash
 * with malformed percent-encoding, such as `#100%`, has no fragment, so this returns
 * `undefined` where `decodeURIComponent` throws a `URIError`.
 */
export const hashFragment = (hash: string): string | undefined => {
  const encoded = hash.startsWith("#") ? hash.slice(1) : hash;

  try {
    return decodeURIComponent(encoded);
  } catch (error) {
    if (error instanceof URIError) return undefined;
    throw error;
  }
};

/**
 * The section that replaced the fragment of `hash` on the page at `slug`. `hash` is the
 * raw `location.hash`. A malformed hash names no section.
 */
export const forwardedSection = (
  slug: string,
  hash: string,
): { readonly slug: string; readonly hash: string } | undefined => {
  const fragment = hashFragment(hash);

  return fragment === undefined ? undefined : movedSection(slug, fragment);
};
