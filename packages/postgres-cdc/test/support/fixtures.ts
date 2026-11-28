import type { Pgoutput } from "pg-logical-replication";
import type { CdcConfig, Table } from "../../src/options.ts";

export const config: CdcConfig = {
  url: "postgres://unused",
  publication: "changes",
  slot: "changes_slot",
  tables: [{ name: "projects" }, { name: "labels" }],
};

export const projects: Table = {
  schema: "public",
  name: "projects",
  key: "id",
  oid: 1,
  keyTypeOid: 23,
};

export const labels: Table = {
  schema: "public",
  name: "labels",
  key: "id",
  oid: 2,
  keyTypeOid: 23,
};

export const relation = (table: Table, full = false): Pgoutput.MessageRelation => ({
  tag: "relation",
  relationOid: table.oid,
  schema: table.schema,
  name: table.name,
  replicaIdentity: full ? "full" : "default",
  keyColumns: [table.key],
  columns: [
    {
      name: table.key,
      flags: 1,
      typeOid: 23,
      typeMod: -1,
      typeSchema: null,
      typeName: null,
      parser: (value) => value,
    },
    {
      name: "name",
      flags: 0,
      typeOid: 25,
      typeMod: -1,
      typeSchema: null,
      typeName: null,
      parser: (value) => value,
    },
  ],
});

export const begin: Pgoutput.MessageBegin = {
  tag: "begin",
  xid: 41,
  commitLsn: "0/100",
  commitTime: 1700000000000000n,
};

export const commit: Pgoutput.MessageCommit = {
  tag: "commit",
  flags: 0,
  commitLsn: "0/100",
  commitEndLsn: "0/120",
  commitTime: 1700000000000000n,
};
