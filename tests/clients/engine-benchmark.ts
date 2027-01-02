// What a server takes to commit, replay, read, back up, and recover, for comparing engines and designs.
// BASINSYNC_SERVER selects the binary, and BASINSYNC_ENGINE its engine. Prints one JSON line.
import assert from "node:assert/strict";
import { mkdirSync, readFileSync, readdirSync, statSync } from "node:fs";
import { eventually, fixture } from "./analogue-fixture";
import { commit, epilogueStatus } from "./client";
import { committedObjects } from "./listing";
import { objectKeys } from "./object-keys";

/** Flows that the Basin has before anything is measured. */
const seeded = Number(Bun.env.BENCH_SEEDED ?? 2000);
/** Backups, each of `BENCH_EVENTS` events. */
const backups = Number(Bun.env.BENCH_BACKUPS ?? 20);
const events = Number(Bun.env.BENCH_EVENTS ?? 10);
const reads = Number(Bun.env.BENCH_READS ?? 4000);

assert(backups * events <= seeded);

const round = (n: number) => +n.toFixed(2);
function summarize(samples: number[]) {
  const sorted = samples.toSorted((a, b) => a - b);
  const at = (q: number) => round(sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))]!);
  return { p50: at(0.5), p99: at(0.99), mean: round(sorted.reduce((sum, one) => sum + one, 0) / sorted.length) };
}
async function timed<T>(work: () => Promise<T>): Promise<number> {
  const started = performance.now();
  await work();
  return performance.now() - started;
}
/** Do every one of `count`, `lanes` at a time. */
async function each(count: number, lanes: number, work: (n: number) => Promise<unknown>) {
  let next = 0;
  await Promise.all(Array.from({ length: lanes }, async () => { while (next < count) await work(next++); }));
}
function size(folder: string): number {
  let all = 0;
  for (const entry of readdirSync(folder, { withFileTypes: true })) {
    const path = `${folder}/${entry.name}`;
    // A server deletes files meanwhile.
    try { all += entry.isDirectory() ? size(path) : statSync(path).size; } catch {}
  }
  return all;
}

const f = await fixture("engine-benchmark");
let scratches = 0;
async function started(bucket: string, extra: Record<string, string> = {}) {
  const scratch = `${f.artifacts}/scratch-${scratches++}`;
  mkdirSync(scratch);
  const before = performance.now();
  const app = await f.server(bucket, {
    BASINSYNC_SCRATCH_DIR: scratch, BASINSYNC_BATCH_MAX: "64", BASINSYNC_BATCH_WAIT_MS: "2", ...extra,
  }, undefined, true, [], 600_000);
  const ready = performance.now() - before;
  const memory = (field: string) => {
    const status = readFileSync(`/proc/${app.process.pid}/status`, "utf8");
    return round(Number(new RegExp(`${field}:\\s+(\\d+)`).exec(status)![1]) / 1024);
  };
  return { ...app, ready, used: () => ({ peak_mib: memory("VmHWM"), now_mib: memory("VmRSS"), disk_mib: round(size(scratch) / 2 ** 20) }) };
}
const flow = (n: number) => `workspace-${n % 97}.document-${n}`;
const blob = new Uint8Array(256).fill(7);
async function put(url: string, flow: string, viewpoint: bigint) {
  const response = await commit(url, flow, blob, viewpoint);
  const text = await response.text();
  assert(response.ok, `${response.status} ${text}`);
}

try {
  const bucket = await f.bucket(), result: Record<string, unknown> = { seeded };
  let app = await started(bucket);
  const seeding = await timed(() => each(seeded, 128, n => put(app.url, flow(n), 1n)));
  result.seed = { per_second: round(seeded / seeding * 1000), ...app.used() };
  await f.stop(app.process);

  // No backup yet, so it replays every event.
  app = await started(bucket);
  result.replay = { ms: round(app.ready), events: (await committedObjects(f.s3, bucket, objectKeys.timeline)).length, ...app.used() };
  const serial: number[] = [], concurrent: number[] = [], read: number[] = [];
  for (let v = 1n; v <= 200n; v++) serial.push(await timed(() => put(app.url, "serial", v)));
  const all = await timed(() => Promise.all(Array.from({ length: 32 }, async (_, lane) => {
    for (let v = 1n; v <= 40n; v++) concurrent.push(await timed(() => put(app.url, `lane-${lane}`, v)));
  })));
  result.commit = { serial_ms: summarize(serial), concurrent_ms: summarize(concurrent), per_second: round(concurrent.length / all * 1000) };
  const reading = await timed(() => each(reads, 16, async n => {
    read.push(await timed(() => epilogueStatus(app.url, flow((n * 7919) % seeded))));
  }));
  result.read = { ms: summarize(read), per_second: round(reads / reading * 1000), ...app.used() };
  await f.stop(app.process);

  // One backup, and then others as the Basin changes.
  const stored = async () => {
    const objects = await committedObjects(f.s3, bucket, objectKeys.kernelHeap);
    return new Map(objects.map(it => [it.Key!.split("/").slice(-1)[0]!, it.Size!]));
  };
  const roots = async () => (await committedObjects(f.s3, bucket, objectKeys.basinEpilogue)).filter(it => it.Key!.startsWith(`${objectKeys.basinEpilogue}0y`)).length;
  app = await started(bucket, { BASINSYNC_BACKUP_INTERVAL_MS: "20" });
  await eventually(roots, count => count === 1, 3_600_000);
  const first = round([...(await stored()).values()].reduce((sum, one) => sum + one, 0) / 2 ** 20);
  await f.stop(app.process);
  const times: number[] = [], sizes: number[] = [];
  let known = await stored();
  app = await started(bucket);
  result.start = { ms: round(app.ready), ...app.used() };
  await f.stop(app.process);
  // Another image, without as many markers to copy. A server that can't add to one makes only images.
  app = await started(bucket, { BASINSYNC_BACKUP_ON_SHUTDOWN: "true", BASINSYNC_BACKUP_CHANGES_PERCENT: "0" });
  await put(app.url, "one-more", 1n);
  const again = { ms: round(await timed(() => f.stop(app.process))) };
  known = await stored();
  for (let n = 0; n < backups; n++) {
    // Each server makes one, when it is told to stop.
    app = await started(bucket, { BASINSYNC_BACKUP_ON_SHUTDOWN: "true", BASINSYNC_BACKUP_INTERVAL_MS: "0" });
    for (let event = 0; event < events; event++) await put(app.url, flow(n * events + event), 2n);
    times.push(await timed(() => f.stop(app.process)));
    const now = await stored();
    sizes.push([...now].filter(([revision]) => !known.has(revision)).reduce((sum, [, size]) => sum + size, 0) / 1024);
    known = now;
  }
  result.backup = { first_mib: first, image: again, later_ms: summarize(times), later_kib: summarize(sizes), total_mib: round(sizes.reduce((sum, one) => sum + one, 0) / 1024) };
  const recovered: number[] = [];
  for (let n = 0; n < 5; n++) { app = await started(bucket); recovered.push(app.ready); if (n === 4) result.recover = { ms: summarize(recovered), ...app.used() }; await f.stop(app.process); }
  console.log(JSON.stringify(result));
} finally {
  await f.close(false);
}
