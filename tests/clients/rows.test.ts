import { expect, test } from "bun:test";
import { toReference } from "./flexbuffer";
import { Basin, sameRows, tuple, type Collection, type Rows, type Tables, type Value } from "./rows";
import { vectors } from "./vectors";

type Shown = null | string | { int: string } | { bytes: string };
const shared = vectors<{ tuples: [Shown, string][]; events: [string, Record<string, string>][] }>("rows");
const bytes = (hex: string) => new Uint8Array(Buffer.from(hex, "hex"));
const events = () => shared.events.map(([hex, state]) => {
  const rows = (toReference(bytes(hex).buffer).toObject() as unknown[])[3] as Rows;
  return { rows, state };
});

test("shared tuples", () => {
  for (const [shown, hex] of shared.tuples) {
    const value: Value = shown === null || typeof shown === "string" ? shown : "int" in shown ? BigInt(shown.int) : bytes(shown.bytes);
    expect(Buffer.from(tuple([value])).toString("hex")).toBe(hex);
  }
});
test("shared events come to the same state", () => {
  const basin = new Basin();
  for (const { rows, state } of events()) { basin.apply(rows); expect({ ...basin.state() }).toEqual(state); }
});
test("a row that isn't what was there is refused", () => {
  const basin = new Basin(), [first, second] = events();
  basin.apply(first!.rows);
  const [name, edit] = Object.entries(second!.rows.edits)[0]!;
  const field = Object.keys(edit.rows[0]![0]!)[0]!;
  edit.rows[0]![0]![field] = "another";
  expect(name).toBe("a");
  expect(() => basin.apply(second!.rows)).toThrow();
});
test("a null is a value, not a default", () => {
  const it: Collection = {
    id: 1, name: "a", group: "basin", dropped: false, key: [1], indexes: [],
    fields: [{ id: 1, name: "id", type: "text", default: null, dropped: false }, { id: 2, name: "b", type: "text", default: "d", dropped: false }],
  };
  const basin = new Basin(), edit = (...rows: Rows["edits"][string]["rows"]) => ({ rules: "1", milestone: "1", parent: null, edits: { a: { key: ["id"], rows } } });
  basin.change({ ...edit([null, { id: "x", b: null }], [null, { id: "y" }]), schema: [[null, it]] });
  expect(basin.tables()).toEqual({ a: [{ id: "x", b: null }, { id: "y", b: "d" }] });
  basin.change({ ...edit([{ b: null }, { id: "x" }], [{ b: "d" }, { id: "y", b: null }]), schema: [] });
  expect(basin.tables()).toEqual({ a: [{ id: "x", b: "d" }, { id: "y", b: null }] });
  expect(() => basin.change({ ...edit([{ b: "d" }, { id: "y", b: "e" }]), schema: [] })).toThrow();
});
test("a backup has every table and row of its Timeline", () => {
  const basin = { flows: [{ id: "a" }], locks: [], kernel_state: [{ id: 1 }], kernel_tasks: [], grants: [{ user: "u" }] };
  const { flows, locks } = basin;
  sameRows("default.turso", { locks, flows }, basin);
  sameRows("kernel.turso", { kernel_state: [{ id: 1n }], tasks: [] }, basin);
  const wrong: Tables[] = [{ flows }, { flows, locks, others: [] }, { flows: [], locks }, {}];
  for (const image of wrong) expect(() => sameRows("default.turso", image, basin)).toThrow();
  expect(() => sameRows("kernel.turso", { kernel_state: [{ id: 1 }] }, basin)).toThrow();
});
