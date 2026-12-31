import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import assert from "node:assert/strict";
import { writeFileSync } from "node:fs";
import { GetObjectCommand, ListBucketsCommand, type S3Client } from "@aws-sdk/client-s3";
import { entryDigest, eventTuples } from "./events";
import { committedObjects } from "./listing";
import { objectKeys } from "./object-keys";
import { fromKey } from "./timeline";

// Keeps the Basin's rows from `ingestrows` alone, as docs/basin-rows.md has them, sharing nothing with the server.
export type Value = null | number | bigint | string | Uint8Array;
export type Collection = {
  id: number; name: string; group: string; dropped: boolean; key: number[];
  fields: { id: number; name: string; type: string; default: Value; dropped: boolean }[];
  indexes: { id: number; fields: number[]; unique: boolean }[];
};
export type Named = Record<string, Value>;
export type Tables = Record<string, Named[]>;
export type Rows = {
  rules: string; milestone: string; parent: string | null; state: Record<string, string>;
  schema: [Collection | null, Collection][];
  edits: Record<string, { key: string[]; rows: [Named | null, Named | null][] }>;
};
/** The FoundationDB tuple encoding of values, whose arrays are nested tuples without nulls. */
export function tuple(values: (Value | boolean | Value[])[], nested = false): Uint8Array {
  const out: number[] = [];
  const ended = (tag: number, bytes: Uint8Array) => {
    out.push(tag);
    for (const byte of bytes) out.push(...(byte ? [byte] : [0, 0xff]));
    out.push(0);
  };
  for (const value of values) {
    if (value === null) { assert(!nested); out.push(0); }
    else if (value instanceof Uint8Array) ended(1, value);
    else if (typeof value === "string") ended(2, new TextEncoder().encode(value));
    else if (Array.isArray(value)) out.push(5, ...tuple(value, true), 0);
    else {
      const n = BigInt(value), size = n === 0n ? 0 : Math.ceil((n < 0n ? -n : n).toString(16).length / 2);
      const shown = n < 0n ? (1n << BigInt(8 * size)) - 1n + n : n;
      out.push(n < 0n ? 0x14 - size : 0x14 + size);
      for (let at = size - 1; at >= 0; at--) out.push(Number((shown >> BigInt(8 * at)) & 0xffn));
    }
  }
  return new Uint8Array(out);
}
const sha384 = (bytes: Uint8Array) => BigInt("0x" + createHash("sha384").update(bytes).digest("hex"));
const hex = (n: bigint) => BigInt.asUintN(384, n).toString(16).padStart(96, "0");
export const ofSchema = (it: Collection) => sha384(tuple([
  0, it.id, it.name, it.dropped, it.group, it.key,
  ...it.fields.flatMap(f => [f.id, f.name, f.type, f.default, f.dropped]),
  ...it.indexes.map(index => [index.id, index.unique ? 1 : 0, ...index.fields]),
]));
export const ofRow = (it: Collection, row: Map<number, Value>) =>
  sha384(tuple([1, it.id, ...[...row].sort(([a], [b]) => a - b).flat()]));

/** What a row has, which may be null, or else the default. */
const valueOf = (row: Map<number, Value>, f: { id: number; default: Value }) => row.has(f.id) ? row.get(f.id)! : f.default;
const same = (a: Value, b: Value) => Buffer.compare(tuple([a]), tuple([b])) === 0;
export class Basin {
  schemas = new Map<number, Collection>();
  rows = new Map<string, Map<number, Value>>();
  sums: Record<string, bigint> = {};
  count(it: Collection, digest: bigint) { this.sums[it.group] = (this.sums[it.group] ?? 0n) + digest; }
  /** Take the event, which has to say truly what state it leaves. */
  apply(rows: Rows) { assert.deepEqual({ ...rows.state }, this.change(rows)); }
  /** Make its changes, and return the state of each group that they change. */
  change({ schema, edits }: Omit<Rows, "state">): Record<string, string> {
    const changed = new Set<string>();
    for (const [before, after] of schema) {
      assert.deepEqual(this.schemas.get(after.id) ?? null, before);
      if (before) this.count(before, -ofSchema(before));
      this.count(after, ofSchema(after)); this.schemas.set(after.id, after); changed.add(after.group);
    }
    for (const [name, { key, rows }] of Object.entries(edits)) {
      const it = [...this.schemas.values()].find(it => it.name === name);
      assert(it, name); changed.add(it.group);
      const field = (name: string) => { const field = it.fields.find(f => f.name === name); assert(field, name); return field; };
      assert.deepEqual(key, it.key.map(id => it.fields.find(f => f.id === id)!.name));
      for (const [before, after] of rows) {
        const whole = (after ?? before)!, at = Buffer.from(tuple([it.id, ...key.map(name => whole[name])])).toString("hex");
        const had = this.rows.get(at);
        // An update's old values are only those that changed; a row that lacks a field has its default.
        assert.equal(had !== undefined, before !== null, `${name}: ${at}`);
        for (const [name, value] of Object.entries(before ?? {})) {
          assert(same(valueOf(had!, field(name)), value), `${it.name}.${name}`);
        }
        if (had) this.count(it, -ofRow(it, had));
        if (!after) { this.rows.delete(at); continue; }
        const row = new Map(Object.entries(after).map(([name, value]) => [field(name).id, value]));
        if (had && before) for (const f of it.fields) {
          assert.equal(same(valueOf(had, f), valueOf(row, f)), !(f.name in before), `${it.name}.${f.name}`);
        }
        this.count(it, ofRow(it, row)); this.rows.set(at, row);
      }
    }
    const now = this.state();
    return Object.fromEntries([...changed].map(group => [group, now[group]!]));
  }
  /** The rows that aren't dropped, whole, in the order of their keys. */
  tables(): Tables {
    const live = [...this.schemas.values()].filter(it => !it.dropped), tables: Tables = {};
    const names = new Map(live.map(it => [Buffer.from(tuple([it.id])).toString("hex"), it]));
    for (const it of live) tables[it.name] = [];
    for (const at of [...this.rows.keys()].sort()) {
      const it = [...names].find(([id]) => at.startsWith(id))?.[1], row = this.rows.get(at)!;
      if (it) tables[it.name].push(Object.fromEntries(it.fields.filter(f => !f.dropped).map(f => [f.name, valueOf(row, f)])));
    }
    return tables;
  }
  state(): Record<string, string> { return Object.fromEntries(Object.entries(this.sums).map(([group, sum]) => [group, hex(sum)])); }
}
export function rowsAt(event: Uint8Array): Rows {
  const found = eventTuples(event).filter(command => command[2] === "sts/0/databasin/ingestrows");
  assert.equal(found.length, 1);
  return found[0][3] as Rows;
}
/** The events of a Timeline that still has them all, in order, or null. */
async function events(s3: S3Client, Bucket: string): Promise<string[] | null> {
  const objects = await committedObjects(s3, Bucket, objectKeys.timeline);
  // Two bytes are a tombstone, and none an invalid entry: an event is gone, and those after it need a backup.
  if (!objects.length || objects.some(o => o.Size! <= 2)) return null;
  const keys = objects.map(o => o.Key!).sort((a, b) => fromKey(a) < fromKey(b) ? -1 : 1);
  return fromKey(keys[0]!) === 1n ? keys : null;
}
const read = async (s3: S3Client, Bucket: string, Key: string): Promise<Uint8Array> =>
  (await s3.send(new GetObjectCommand({ Bucket, Key }))).Body!.transformToByteArray();
/** The Basin's rows after this Milestone, or the latest. */
export async function replay(s3: S3Client, bucket: string, through?: bigint): Promise<Tables> {
  const keys = await events(s3, bucket), basin = new Basin();
  assert(keys, `${bucket} hasn't every event`);
  for (const key of keys) if (through === undefined || fromKey(key) <= through) basin.apply(rowsAt(await read(s3, bucket, key)));
  return basin.tables();
}
/** A backup's image as SQLite reads it, from a new file at `path`; without the engine's own tables, and the record of its Milestone. */
export function tablesIn(image: Uint8Array, path: string): { milestone: string; tables: Tables } {
  const plain = new Uint8Array(image);
  // Turso marks a database that has several versions, which SQLite wouldn't open. An image has only one.
  plain[18] = plain[19] = 1;
  writeFileSync(path, plain);
  const db = new Database(path, { readonly: true });
  try {
    assert.deepEqual(db.query("PRAGMA integrity_check").all(), [{ integrity_check: "ok" }]);
    const names = (db.query("SELECT name FROM sqlite_schema WHERE type='table'").all() as { name: string }[])
      .map(({ name }) => name).filter(name => !name.startsWith("sqlite_") && !name.startsWith("__turso_"));
    const all = (name: string) => db.query(`SELECT * FROM "${name}"`).all() as Named[];
    const { milestone } = all("basin")[0] as { milestone: string };
    return { milestone, tables: Object.fromEntries(names.filter(name => name !== "basin").map(name => [name, all(name)])) };
  } finally { db.close(); }
}
/** Rows with neither an order, nor kinds of numbers or bytes. */
const plainly = (rows: Named[]) => rows.map(row => JSON.stringify(Object.keys(row).sort().map(name => {
  const value = row[name]!;
  return [name, value instanceof Uint8Array ? { bytes: Buffer.from(value).toString("hex") } : typeof value === "bigint" ? Number(value) : value];
}))).sort();
/** The database that has a collection. */
const databaseOf = (name: string) => name.startsWith("kernel") ? "kernel.turso" : ["api_keys", "grants"].includes(name) ? "auth.turso" : "default.turso";
/** Backups have what their Timeline says: the database of this name has all of its tables, and these rows. */
export function sameRows(database: "default.turso" | "kernel.turso", image: Tables, basin: Tables): void {
  const of = (name: string) => database === "kernel.turso" && basin[`kernel_${name}`] ? `kernel_${name}` : name;
  assert.deepEqual(Object.keys(image).map(of).sort(), Object.keys(basin).filter(name => databaseOf(name) === database).sort());
  for (const name of Object.keys(image)) assert.deepEqual(plainly(image[name]!), plainly(basin[of(name)]!), name);
}
/**
 * Once a suite's servers are gone, keep the rows of each Timeline in its buckets that still has every event, and fail the suite
 * if an event says anything but what follows from those before it. `except` names buckets where a scenario wrote events itself.
 */
export async function checkRows(s3: S3Client, except: string[] = []): Promise<void> {
  const collections = new Set<string>();
  let count = 0;
  const check = async (Bucket: string) => {
    const keys = await events(s3, Bucket);
    if (!keys) return;
    const basin = new Basin();
    let parent: string | null = null;
    for (const [n, Key] of keys.entries()) {
      try {
        assert.equal(fromKey(Key), BigInt(n + 1));
        const event = await read(s3, Bucket, Key);
        const rows = rowsAt(event);
        assert.deepEqual([rows.milestone, rows.parent], [String(n + 1), parent]);
        basin.apply(rows);
        // Clients can read an event that has a marker of theirs, but may learn nothing of keys or grants from it.
        if (rows.state.auth) assert(eventTuples(event).every(command => /\/(commitauth|ingest\w+)$/.test(String(command[2]))));
        for (const name of Object.keys(rows.edits)) collections.add(name);
        parent = entryDigest(event); count++;
      } catch (error) { throw new Error(`${Bucket}, event ${n + 1}: ${error}`, { cause: error }); }
    }
  };
  for (const { Name } of (await s3.send(new ListBucketsCommand({}))).Buckets ?? []) {
    if (except.includes(Name!)) continue;
    try { await check(Name!); } catch (error) { console.log(`FAIL rows: ${error}`); process.exitCode = 1; }
  }
  console.log(`ROWS ${count} events, of ${[...collections].sort().join(" ")}`);
}
