import assert from "node:assert/strict";
import { closeSync, mkdirSync, mkdtempSync, openSync, writeFileSync, readFileSync, readdirSync, statSync } from "node:fs";
import { createServer, createConnection } from "node:net";
import { resolve } from "node:path";
import { spawn } from "bun";
import { DeleteObjectCommand, HeadObjectCommand, CopyObjectCommand, CreateBucketCommand, GetObjectCommand, PutObjectCommand, S3Client } from "@aws-sdk/client-s3";
import { encode as flexEncode } from "flatbuffers/js/flexbuffers.js";
import { toObject, encode as extensionEncode } from "./flexbuffer";
import { allocations, commit, form, epilogueStatus as fullStatus, latestBlob, leases, sha384, sha384Bytes, type ApiError, type CommitResponse, type Timelines, type ViewpointMismatch, reserveHeap, resolvePointers, type HeapResponse, type HeapNode, type Pointer, type Resolutions } from "./client";
import { parse, stringify } from "./json0";
import { key, fromKey } from "./timeline";
import { decodeBulkOrder } from "./bulkorder";
import { key as epilogueKey, encode as lex, decode as unlex } from "./lexidecimal";
import { encodeEvent, markerAt, editsAt, legacyEditsAt, entriesAt, rangesAt, eventTuples, encodeTuples, encodeWalEvent, entryDigest, commandFrames, trimMargins, type WalEdit, type Marker } from "./events";
import { ingestWal } from "./wal";
import { all as envelopes, before as previousEnvelope, message as envelopeMessage, wrap as wrapEnvelope } from "./envbuf";
import { stress } from "./stress";
import { s3Fixture } from "./s3-fixture";
import { objectKeys } from "./object-keys";
import { checkRows } from "./rows";
import { scenario, passed, report } from "./scenarios";
import { vectors } from "./vectors";
import { committedKeys, committedObjects } from "./listing";

// Cursor cases below assert positions; full capability
// responses and their byte ranges are exercised separately.
function payload<T extends {timelines:Timelines}>(value:T){
  assert(typeof value.timelines?.basin?.milestone==="bigint"&&value.timelines.basin.milestone>=0n,"every API response carries its durable Basin prefix");
  const {timelines,...body}=value;return body;
}
function positions(value:Awaited<ReturnType<typeof fullStatus>>){return {...payload(value),latest:value.latest?{viewpoint:value.latest.viewpoint}:null};}
async function epilogueStatus(...args:Parameters<typeof fullStatus>){return positions(await fullStatus(...args));}

const root = resolve(import.meta.dir,"../..");
mkdirSync(`${root}/.local`, { recursive: true });
const artifacts = mkdtempSync(`${root}/.local/timeline-`);
const processes: ReturnType<typeof spawn>[] = [];
const processLogs=new Map<ReturnType<typeof spawn>,string>();
const relays: ReturnType<typeof Bun.serve>[] = [];
const credentials = { accessKeyId: "basinsync-test", secretAccessKey: "basinsync-test-secret" };
async function timeout<T>(promise: Promise<T>, ms = 15_000): Promise<T> {
  let timer: ReturnType<typeof setTimeout>;
  try { return await Promise.race([promise, new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error("deadline exceeded")), ms);
  })]); } finally { clearTimeout(timer!); }
}
async function freePort(): Promise<number> {
  const socket = createServer();
  await new Promise<void>((yes,no) => { socket.once("error",no); socket.listen(0,"127.0.0.1",yes); });
  const address = socket.address(); assert(address && typeof address !== "string");
  await new Promise<void>((yes,no) => socket.close(e => e ? no(e) : yes()));
  return address.port;
}
let serial = 0;
function launch(command: string[], env: Record<string,string>) {
  const logPath=`${artifacts}/process-${serial++}.log`;
  const log = openSync(logPath,"w");
  const p = spawn(command,{cwd:root,env:{...Bun.env,...env},stdout:log,stderr:log});
  closeSync(log); processes.push(p);processLogs.set(p,logPath); return p;
}
async function stop(p: ReturnType<typeof spawn>) {
  if (p.exitCode !== null) return;
  p.kill("SIGINT");
  try { await timeout(p.exited,6000); } catch { p.kill("SIGKILL"); await p.exited; }
}
async function ready(p: ReturnType<typeof spawn>, probe: () => Promise<unknown>) {
  const until = Date.now()+60000;
  while(Date.now()<until) {
    assert.equal(p.exitCode,null,`process exited; logs: ${artifacts}`);
    try { await probe(); return; } catch { await Bun.sleep(20); }
  }
  throw new Error(`readiness deadline; logs: ${artifacts}`);
}
const endpoint = `http://127.0.0.1:${await freePort()}`;
const s3 = new S3Client({ endpoint, region:"us-east-1", forcePathStyle:true, credentials, maxAttempts:1 });
async function bucket() {
  const name = `timeline-test-${serial++}`;
  await s3.send(new CreateBucketCommand({ Bucket:name })); return name;
}
function serverProcess(bucket: string, s3Endpoint: string, address: string, options:Record<string,string>={}) {
  return launch([Bun.env.BASINSYNC_SERVER??`${root}/target/debug/basinsync`],{
    BASINSYNC_LOG_FORMAT:"json",S3_ENDPOINT:s3Endpoint,S3_BUCKET:bucket,AWS_REGION:"us-east-1",
    AWS_ACCESS_KEY_ID:credentials.accessKeyId,AWS_SECRET_ACCESS_KEY:credentials.secretAccessKey,
    AWS_SESSION_TOKEN:"",BASINSYNC_LISTEN:address,BASINSYNC_BACKUP_MIN_BYTES:"0",BASINSYNC_BACKUP_MIN_GETS:"0",BASINSYNC_CLEANUP_INTERVAL_MS:"0",BASINSYNC_BULK_MAX_AGE_MS:"0",BASINSYNC_BACKUP_INTERVAL_MS:"0",BASINSYNC_STATUS_PROBE_MAX_AGE_MS:"0",...options,
  });
}
async function server(bucket: string, s3Endpoint = endpoint, options:Record<string,string>={}) {
  const address = `127.0.0.1:${await freePort()}`;
  const p = serverProcess(bucket,s3Endpoint,address,options); const url = `http://${address}`;
  await ready(p,async () => {
    const r = await fetch(`${url}/ready`); assert.equal(r.status,404); await r.text();
  });
  return {process:p,url,log:processLogs.get(p)!};
}
function relay(after: (request: Request, response: Response) => Promise<Response> | Response,before?: (request:Request)=>Promise<void | Response>) {
  const service = Bun.serve({hostname:"127.0.0.1",port:0,async fetch(request) {
    const url = new URL(request.url);
    const early=await before?.(request);if(early)return early;
    const response = await fetch(`${endpoint}${url.pathname}${url.search}`,{
      method:request.method,headers:request.headers,
      body:["GET","HEAD"].includes(request.method) ? undefined : await request.arrayBuffer(),
      redirect:"manual",
    });
    return after(request,response);
  }});
  relays.push(service);
  return {service,url:`http://127.0.0.1:${service.port}`};
}
// Ordering waits observe the documented metrics rather than log text:
// admitted commits (finished plus in flight), prepared commits (admitted minus
// those still queued for preparation), and prepared batches (finished, queued,
// or publishing).
type Progress={admitted:number;prepared:number;batches:number};
async function progress(app:{url:string}):Promise<Progress>{
  const text=await (await fetch(`${app.url}/metrics`,{signal:AbortSignal.timeout(5000)})).text();
  // Series without a label also count, so these waits test ordering, not label
  // conformance (the observability suite checks labels).
  const sum=(name:string,labels:Record<string,string>={})=>text.split("\n")
    .filter(l=>(l.startsWith(name+"{")||l.startsWith(name+" "))&&Object.entries(labels).every(([k,v])=>l.includes(`${k}="${v}"`)||!l.includes(`${k}="`)))
    .reduce((total,l)=>total+Number(l.slice(l.lastIndexOf(" ")+1)),0);
  const commit={operation:"commit"};
  const admitted=sum("basinsync_submissions_total",commit)+sum("basinsync_submissions_inflight",commit);
  return {admitted,prepared:admitted-sum("basinsync_requests_queued",commit),
    batches:sum("basinsync_batches_total")+sum("basinsync_batches_queued")+sum("basinsync_batches_publishing")};
}
async function reach(app:{url:string},key:keyof Progress,count:number){
  const deadline=Date.now()+15000;let last:Progress|undefined;
  while(!(last=await progress(app).catch(()=>undefined))||last[key]<count){
    assert(Date.now()<deadline,`${key} never reached ${count}: ${JSON.stringify(last)}`);await Bun.sleep(2);
  }
}
// Start a request and return once the server has admitted it, so successive
// requests reach its queue in order. The pending result is boxed so awaiting
// this helper does not await the request.
async function admit<T>(app:{url:string},send:()=>Promise<T>):Promise<[Promise<T>]>{
  const {admitted}=await progress(app);const pending=send();pending.catch(()=>{});
  await reach(app,"admitted",admitted+1);return [pending];
}
const bytes = (s: string) => new TextEncoder().encode(s);
async function status(r: Response, expected: number) {
  const body = await r.text();
  assert.equal(r.status,expected,body);
  if (new URL(r.url).pathname.startsWith("/api/v0/")) {
    assert.match(r.headers.get("content-type") ?? "", /^application\/json/);
    const decoded = parse<ApiError | CommitResponse | ViewpointMismatch>(body);
    payload(decoded);
    if (expected === 409) {
      assert("next" in decoded && typeof decoded.next.viewpoint === "bigint");
    } else if (expected >= 400) {
      assert("error" in decoded && typeof decoded.error === "string");
      assert("message" in decoded && typeof decoded.message === "string");
    }
  }
}
async function createFlows(url:string,...flows:string[]){
  for(const flow of flows)await status(await commit(url,flow,new Uint8Array(),1n),201);
}
async function seedFlows(bucket:string,...flows:string[]){
  const app=await server(bucket);
  try { await createFlows(app.url,...flows); } finally { await stop(app.process); }
}
async function mismatch(r: Response, next: bigint) {
  assert.equal(r.status,409);
  const body = await r.text();
  const response=parse<ViewpointMismatch>(body);
  assert.deepEqual(JSON.parse(body),{next:{viewpoint:`0x${next.toString(16)}`},timelines:{basin:{milestone:`0x${response.timelines.basin.milestone.toString(16)}`}}});
  assert.deepEqual(payload(response),{next:{viewpoint:next}});
}
/** A reservation refuses a staging area of any Viewpoint but the next, and what it was to hold. */
async function misplaced(r: Response, next: bigint) {
  await status(r.clone(),200);
  const {retainers,errors,results}=parse<HeapResponse>(await r.text());
  assert.equal(retainers![0].code,"viewpoint_mismatch");assert.deepEqual(retainers![0].next,{viewpoint:next});
  assert(Object.values(errors!).every(e=>e.code==="invalid_root"));assert.equal(results,null);
}
async function get(bucket: string, milestone: bigint) {
  const r = await s3.send(new GetObjectCommand({Bucket:bucket,Key:key(milestone)}));
  return r.Body!.transformToByteArray();
}
async function assertManifestRange(bucket:string,milestone:bigint,stored?:Uint8Array){
  stored??=await get(bucket,milestone);
  const frame=commandFrames(stored).filter(e=>e.format!==6).at(-1)!;
  const head=await s3.send(new HeadObjectCommand({Bucket:bucket,Key:key(milestone)}));
  const range=head.Metadata?.["manifest-range"];
  assert.equal(range,`bytes=${frame.start}-${frame.end-1}`);
  const selected=await s3.send(new GetObjectCommand({Bucket:bucket,Key:key(milestone),Range:range}));
  assert.equal(selected.$metadata.httpStatusCode,206);
  assert.deepEqual(await selected.Body!.transformToByteArray(),stored.slice(frame.start,frame.end));
}
const marker = (blob: Uint8Array, viewpoint="1"): Marker => ({blob,viewpoint,sha384:sha384(blob),edges:[],context:{},covers:"0",leases:null});
/** Buckets with events that no server wrote. */
const wrote:string[]=[];
async function seed(bucket: string, milestone: bigint, payload: Uint8Array) {
  wrote.push(bucket);
  await s3.send(new PutObjectCommand({Bucket:bucket,Key:key(milestone),Body:payload}));
}
async function badStartup(bucket: string) {
  assert.equal(await timeout(serverProcess(bucket,endpoint,"127.0.0.1:0").exited),1);
}

function isBasinPut(request:Request){const path=new URL(request.url).pathname;return request.method==="PUT"&&path.includes("/epilogue/0y")&&!path.includes(`/${objectKeys.userFlows}`);}
// A Flow's revision is observable through its Epilogue keys,
// userspace/flows/<flow>/<revision>/epilogue/..., once markers or signs land there,
// and from the documented Turso state edits before any object exists; both
// sources must agree.
async function flowRevisions(b:string):Promise<Record<string,string>> {
  const revisions:Record<string,string>={};
  for(const key of await committedKeys(s3,b,objectKeys.userFlows)){
    const [flow,revision]=key.slice(objectKeys.userFlows.length).split("/");
    if(!flow||!revision)continue;
    assert.match(revision,/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    assert(!revisions[flow]||revisions[flow]===revision,`Flow ${flow} has more than one revision`);
    revisions[flow]=revision;
  }
  const internal=await materializedRevisions(b);
  for(const [flow,revision] of Object.entries(revisions))assert.equal(internal[flow],revision,`Flow ${flow} keys disagree with materialized state`);
  return {...internal,...revisions};
}
async function materializedRevisions(b:string):Promise<Record<string,string>> {
  let image:Uint8Array|undefined;
  for(const m of (await committedKeys(s3,b,objectKeys.timeline)).map(fromKey).sort((a,b)=>a<b?-1:1)){
    const d=editsAt(await get(b,m)).turso["default.turso"]!;
    image??=new Uint8Array(d.logical.base!);
    if("segments" in d.physical)image=ingestWal(image,d.physical.segments);
    else{const next=new Uint8Array(d.physical.size);next.set(image.subarray(0,next.length));for(const p of d.physical.pages)next.set(p.data,(p.number-1)*16384);image=next;}
  }
  assert(image);const path=`${artifacts}/revisions-${serial++}.turso`;writeFileSync(path,image);
  const p=spawn([`${root}/target/debug/examples/frame-fixture`,"--revisions",path],{cwd:root,stdout:"pipe",stderr:"inherit"});
  const revisions=await new Response(p.stdout).json() as Record<string,string>;assert.equal(await p.exited,0);
  for(const revision of Object.values(revisions))assert.match(revision,/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  return revisions;
}
const revisions=new Map<string,string>();
async function flowPrefix(b:string,flow:string){
  flow=flow.toLowerCase();
  const cacheKey=JSON.stringify([b,flow]);let revision=revisions.get(cacheKey);
  if(!revision){revision=(await eventually(()=>flowRevisions(b),r=>!!r[flow]))[flow]!;revisions.set(cacheKey,revision);}
  return `${objectKeys.userFlows}${flow.toLowerCase()}/${revision}/epilogue/`;
}
async function signKey(b:string,flow:string,vp:bigint){return `${await flowPrefix(b,flow)}${lex(vp)}`;}
async function exists(b:string,key:string){try{await s3.send(new HeadObjectCommand({Bucket:b,Key:key,IfMatch:"*"}));return true;}catch(e){if([404,412].includes((e as {$metadata: {httpStatusCode:number}}).$metadata.httpStatusCode))return false;throw e;}}
async function flowKey(b:string,flow:string,vp:bigint){return `${await flowPrefix(b,flow)}${epilogueKey(vp).slice(objectKeys.basinEpilogue.length)}`;}
async function flowBlob(bucket:string,flow:string,viewpoint:bigint):Promise<Uint8Array|null>{
  try{
    const response=await s3.send(new GetObjectCommand({Bucket:bucket,Key:await flowKey(bucket,flow,viewpoint)}));
    return envelopeMessage(await response.Body!.transformToByteArray());
  }catch(error){
    if((error as {$metadata?:{httpStatusCode?:number}}).$metadata?.httpStatusCode===404)return null;
    throw error;
  }
}
async function eventually<T>(read:()=>Promise<T>,done:(value:T)=>boolean):Promise<T>{
  const deadline=Date.now()+15000;let last:unknown;
  while(Date.now()<deadline){try{const value=await read();if(done(value))return value;last=value;}catch(error){last=error;}await Bun.sleep(10);}
  throw new Error(`condition not reached: ${JSON.stringify(last,(_key,value)=>typeof value==="bigint"?value.toString():value)}; ${artifacts}`);
}
async function basinBackup(bucket:string){
  const list=await committedObjects(s3,bucket,objectKeys.basinEpilogue);
  const key=list.find(o=>o.Size!>=16&&o.Key!.startsWith(`${objectKeys.basinEpilogue}0y`))?.Key;if(!key)return null;
  const response=await s3.send(new GetObjectCommand({Bucket:bucket,Key:key}));
  const object=await response.Body!.transformToByteArray();
  const marker=envelopeMessage(object);
  let blob=marker;
  if(new TextDecoder().decode(marker.subarray(0,16))!=="SQLite format 3\0"){
    const graph=toObject(marker) as {databases:Record<string,{id:string;revision:string}>};
    const node=graph.databases["default.turso"];
    for(const generation of ["old","young"]){
      try{const image=await s3.send(new GetObjectCommand({Bucket:bucket,Key:`${objectKeys.kernelHeap}${generation}/${node.id}/${node.revision}`}));blob=await image.Body!.transformToByteArray();break;}
      catch(error){if(generation==="young"||(error as {$metadata?:{httpStatusCode?:number}}).$metadata?.httpStatusCode!==404)throw error;}
    }
  }
  return {key,milestone:BigInt(response.Metadata!.milestone),metadata:response.Metadata!,object,marker,blob};
}
async function inspectImage(blob:Uint8Array){
  const path=`${artifacts}/inspect-${serial++}.turso`;writeFileSync(path,blob);
  const inspector=spawn([`${root}/target/debug/examples/frame-fixture`,"--inspect",path],{cwd:root,stdout:"pipe",stderr:"inherit"});
  const value=await new Response(inspector.stdout).json() as {milestone:string;flows:Record<string,string>};assert.equal(await inspector.exited,0);return value;
}

try {
  const gatewayConfig=s3Fixture(root,endpoint,`${artifacts}/s3`,credentials);
  const gateway = launch(gatewayConfig.command,gatewayConfig.env);
  await ready(gateway,async()=>{await s3.send(new CreateBucketCommand({Bucket:"readiness"}));});
  const b = await bucket();
  // A successful COPY alone does not prove its destination conditions are atomic.
  await scenario("0zg1 timeline race", "conditional COPY enforces source ETags and atomic destination preconditions", async () => {
    const sources=await Promise.all(Array.from({length:8},async(_,n)=>{
      const Key=`conformance/source-${n}`,Body=bytes(`source-${n}`);
      const result=await s3.send(new PutObjectCommand({Bucket:b,Key,Body}));return {Key,Body,etag:result.ETag!};
    }));
    const Key="conformance/winner";
    const results=await Promise.all(sources.map(async source=>{
      try{await s3.send(new CopyObjectCommand({Bucket:b,Key,CopySource:`${b}/${source.Key}`,CopySourceIfMatch:source.etag,IfNoneMatch:"*"}));return 200;}
      catch(error){return (error as {$metadata?:{httpStatusCode?:number}}).$metadata?.httpStatusCode;}
    }));
    assert.equal(results.filter(s=>s===200).length,1,"conditional COPY must have one winner");
    assert.equal(results.filter(s=>s===412).length,7);
    const winner=sources[results.indexOf(200)];
    assert.deepEqual(await (await s3.send(new GetObjectCommand({Bucket:b,Key}))).Body!.transformToByteArray(),winner.Body);
    await assert.rejects(s3.send(new CopyObjectCommand({Bucket:b,Key:"conformance/bad-source",CopySource:`${b}/${winner.Key}`,CopySourceIfMatch:'"incorrect"',IfNoneMatch:"*"})),(error:any)=>error.$metadata?.httpStatusCode===412);
    await assert.rejects(s3.send(new CopyObjectCommand({Bucket:b,Key,CopySource:`${b}/${winner.Key}`,IfMatch:'"incorrect"'})),(error:any)=>error.$metadata?.httpStatusCode===412);
    console.log("put of success: COPY enforces source ETags and atomic destination preconditions");
  });
  const a = bytes("359");assert(sha384(a).startsWith("00"));
  // Sequence writes are plain conditional creates: no validator is required to differ from anything.
  await scenario("0zg1 timeline race", "conditional creates without validator checks, empty-margin signs, two-byte tombstones, immutable tombstones, and halting at zero-byte invalid entries (1/3)", async () => {
    const b=await bucket();
    const proxy=relay((_,response)=>response,async request=>{
      const path=new URL(request.url).pathname;
      if(request.method==="PUT"&&(path.includes(`/${objectKeys.timeline}`)||path.includes("/epilogue/"))&&!request.headers.has("if-match")){
        assert.equal(request.headers.get("if-none-match"),"*","sequence entries are created only where absent");
      }
    });
    let app=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"10",BASINSYNC_BACKUP_INTERVAL_MS:"10"});
    await status(await commit(app.url,"signed",a,1n),201);
    // A PromotionSign is one empty margin, so a LIST tells it from a tombstone by length.
    const sign=await signKey(b,"signed",1n);await eventually(()=>s3.send(new HeadObjectCommand({Bucket:b,Key:sign})),head=>head.ContentLength===16);
    const signFrames=envelopes(await (await s3.send(new GetObjectCommand({Bucket:b,Key:sign}))).Body!.transformToByteArray());
    assert.equal(signFrames.length,1);assert.equal(signFrames[0]!.format,6);assert.equal(signFrames[0]!.content.length,0);
    await eventually(()=>basinBackup(b),Boolean);await stop(app.process);
    // A tombstone past the latest checkpoint is not a checkpoint.
    const cp=await basinBackup(b);assert(cp);const vp=~unlex(cp.key.slice(objectKeys.basinEpilogue.length));
    await s3.send(new PutObjectCommand({Bucket:b,Key:epilogueKey(vp+1n),Body:new Uint8Array([0xde,0xad])}));
    app=await server(b,proxy.url);assert.equal((await fullStatus(app.url,"signed")).latest?.viewpoint,1n);await stop(app.process);
  });
  await scenario("0zg1 timeline race", "conditional creates without validator checks, empty-margin signs, two-byte tombstones, immutable tombstones, and halting at zero-byte invalid entries (2/3)", async () => {
    const b=await bucket();let armed=false;
    const proxy=relay((_,response)=>response,async request=>{
      if(armed&&request.method==="PUT"&&new URL(request.url).pathname.endsWith(`/${key(1n)}`)){armed=false;await s3.send(new PutObjectCommand({Bucket:b,Key:key(1n),Body:new Uint8Array([0xde,0xad])}));}
    });
    const app=await server(b,proxy.url);armed=true;await status(await commit(app.url,"tombstone",a,1n),503);assert.equal(await timeout(app.process.exited),1);
    assert.deepEqual(await get(b,1n),new Uint8Array([0xde,0xad]),"a competing tombstone can never be replaced");await badStartup(b);
  });
  // A zero-byte object at a sequence key is an invalid entry, perhaps an operator's poison pill; a server that reads one halts.
  for(const at of ["timeline","basin epilogue"]){
    await scenario("0zg1 timeline race", `conditional creates without validator checks, empty-margin signs, two-byte tombstones, immutable tombstones, and halting at zero-byte invalid entries (3/3, at=${at})`, async () => {
      const b=await bucket();let app=await server(b,endpoint,{BASINSYNC_BACKUP_INTERVAL_MS:"10"});
      await status(await commit(app.url,"poisoned",a,1n),201);await eventually(()=>basinBackup(b),Boolean);await stop(app.process);
      const cp=await basinBackup(b);assert(cp);const vp=~unlex(cp.key.slice(objectKeys.basinEpilogue.length));
      const tail=(await committedKeys(s3,b,objectKeys.timeline)).map(fromKey).reduce((x,y)=>x>y?x:y),Key=at==="timeline"?key(tail+1n):epilogueKey(vp+1n),poison={Bucket:b,Key,Body:new Uint8Array(),Metadata:{control:"plane"}};
      await s3.send(new PutObjectCommand(poison));await badStartup(b);
      assert.equal((await s3.send(new HeadObjectCommand({Bucket:b,Key}))).ContentLength,0,"the invalid entry is left in place");
    });
  }
  // Publication pipelines: the next batch is admitted while the first upload is held, and its digest chains to the stored bytes.
  await scenario("0zg1 timeline race", "stable pipelined Timeline digest, archive handoff, and recovery", async () => {
    const b=await bucket(),entered=Promise.withResolvers<void>(),release=Promise.withResolvers<void>();
    const proxy=relay(async(request,response)=>{
      if(request.method==="PUT"&&new URL(request.url).pathname.endsWith(`/${key(1n)}`)&&response.ok){entered.resolve();await release.promise;}
      return response;
    });
    const app=await server(b,proxy.url,{BASINSYNC_BULK_MAX_AGE_MS:"10",BASINSYNC_BULK_TARGET_BYTES:"1",BASINSYNC_BATCH_MAX:"1",BASINSYNC_BATCH_WAIT_MS:"0"});let done=0;
    const first=fetch(`${app.url}/api/v0/epilogue`,{method:"PUT",body:form("pipelined",a,1n),signal:AbortSignal.timeout(120000)}).then(r=>{done++;return r});await timeout(entered.promise);
    const next=fetch(`${app.url}/api/v0/epilogue`,{method:"PUT",body:form("pipelined",bytes("second"),2n),signal:AbortSignal.timeout(120000)}).then(r=>{done++;return r});await reach(app,"batches",2);assert.equal(done,0);
    release.resolve();await status(await first,201);await status(await next,201);
    const payload=await get(b,1n);assert.equal(envelopes(payload).at(-1)!.format===6,false,"servers append no margins");
    // Each event makes a BulkOrder of its own, and the first event's key sorts last.
    const archives=await eventually(()=>committedObjects(s3,b,objectKeys.analogue),r=>r.length>0);
    const archived=await s3.send(new GetObjectCommand({Bucket:b,Key:archives.at(-1)!.Key!})),body=await archived.Body!.transformToByteArray(),order=decodeBulkOrder(body);
    assert.deepEqual(order.events[0],payload,"archive handoff keeps the accepted event's bytes");
    assert.equal(archived.Metadata!["bulkmanifest-range"],`bytes=${order.range.start}-${order.range.end-1}`);
    assert.equal((editsAt(await get(b,2n)).turso["default.turso"] as WalEdit).physical.parent,entryDigest(payload));await assertManifestRange(b,1n,payload);await stop(app.process);
    const replayed=await server(b);assert.equal((await fullStatus(replayed.url,"pipelined")).latest?.viewpoint,2n);await stop(replayed.process);
    const backed=await server(b,endpoint,{BASINSYNC_BACKUP_INTERVAL_MS:"10"});await eventually(()=>basinBackup(b),cp=>(cp?.milestone??0n)>=2n);await stop(backed.process);
    const restored=await server(b);assert.deepEqual(await latestBlob((await fullStatus(restored.url,"pipelined")).latest!),bytes("second"));await stop(restored.process);
  });
  // Without a recovery anchor, LIST is the documented way to find the tail.
  await scenario("0zg1 timeline race", "unanchored recovery finds the Timeline tail with one ordered LIST", async () => {
    const b=await bucket(),unanchored={BASINSYNC_BACKUP_INTERVAL_MS:"0"},writer=await server(b,endpoint,unanchored);
    for(let n=0;n<3;n++)await status(await commit(writer.url,"bounds",bytes(`marker-${n}`),BigInt(n+1)),201);
    await stop(writer.process);
    const reads:{method:string;url:URL}[]=[];
    const proxy=relay((request,response)=>{reads.push({method:request.method,url:new URL(request.url)});return response;});
    const restored=await server(b,proxy.url,unanchored);
    assert(reads.some(r=>r.method==="GET"&&r.url.searchParams.get("prefix")===objectKeys.timeline),"find the tail with an ordered LIST");
    assert(!reads.some(r=>r.method==="HEAD"&&r.url.pathname.includes(`/${objectKeys.timeline}`)&&![key(3n),key(4n)].some(k=>r.url.pathname.endsWith(`/${k}`))),"LIST gives the tail without exponential probes; only the tail and the position past it may be checked");
    assert.equal((await fullStatus(restored.url,"bounds")).latest?.viewpoint,3n);
    await status(await commit(restored.url,"bounds",bytes("marker-3"),4n),201);
    assert.equal(markerAt(await get(b,4n),"bounds").viewpoint,"4");await stop(restored.process);
  });
  // Compaction replaces a marker with a tombstone by If-Match on the marker's ETag; replacement must have one winner.
  await scenario("0zg1 timeline race", "conditional replacement by If-Match chooses one winner and rejects stale validators", async () => {
    const b=await bucket(),Key=epilogueKey(42n);
    const original=await s3.send(new PutObjectCommand({Bucket:b,Key,Body:wrapEnvelope(bytes("marker"),0),IfNoneMatch:"*"}));
    const outcomes=await Promise.all(Array.from({length:8},async(_,n)=>{try{await s3.send(new PutObjectCommand({Bucket:b,Key,Body:wrapEnvelope(bytes(`winner-${n}`),0),IfMatch:original.ETag}));return 200;}catch(e){return (e as {$metadata:{httpStatusCode:number}}).$metadata.httpStatusCode;}}));
    assert.equal(outcomes.filter(s=>s===200).length,1);assert.equal(outcomes.filter(s=>s===412).length,7);
    await assert.rejects(s3.send(new PutObjectCommand({Bucket:b,Key,Body:new Uint8Array([0xde,0xad]),IfMatch:original.ETag})),(e:any)=>e.$metadata.httpStatusCode===412);
  });
  // Flow Epilogue contents must never become a source of Basin state.
  await s3.send(new PutObjectCommand({Bucket:b,Key:`${objectKeys.userFlows}unrelated/epilogue/0`,Body:bytes("legacy, not a Timeline")}));
  const flowA = "0x-first", flowB = "__proto__";
  // The writer/observer pair and its stress history are shared by the next steps, so they run as one scenario.
  await scenario("0zg1 timeline race", "Flow isolation, stress, and replay with a shared writer and observer", async () => {
  const trace: {method:string;url:URL}[] = [];
  const traced = relay((r,response)=>{ trace.push({method:r.method,url:new URL(r.url)}); return response; });
  let writer = await server(b,traced.url);
  const observer = await server(b,traced.url);

  await scenario("0zg1 timeline race", "Flow isolation, validation, prototype-safe ids, and live Timeline refresh", async () => {
    const name=await bucket(),app=await server(name,endpoint,{BASINSYNC_BACKUP_INTERVAL_MS:"10"});
    const node:HeapNode={auth:[0,0,bytes("flow-id-case-test")],length:1,edges:[]};
    const flowIds=vectors<{normalized:[string,string][];maxLength:number;invalid:string[]}>("flow-ids");
    const [mixed,canonical]=flowIds.normalized[0]!;
    await status(await commit(app.url,canonical,a,1n),201);
    const staged=await reserveHeap(app.url,mixed,2n,[node]);await status(staged.clone(),200);
    await assertManifestRange(name,parse<HeapResponse>(await staged.text()).timelines.basin.milestone);
    assert.equal((await fullStatus(app.url,mixed)).latest?.viewpoint,1n);
    await mismatch(await commit(app.url,mixed,a,1n),2n);
    await misplaced(await reserveHeap(app.url,mixed,1n,[node]),2n);
    const longest="A".repeat(flowIds.maxLength);
    const longestResponse=await commit(app.url,longest,a,1n);await status(longestResponse.clone(),201);
    const portableTip=parse<CommitResponse>(await longestResponse.text()).timelines.basin.milestone;
    assert.equal((await fullStatus(app.url,longest.toLowerCase())).latest?.viewpoint,1n);
    for(const invalid of [...flowIds.invalid,"a".repeat(flowIds.maxLength+1)]){
      await status(await commit(app.url,invalid,a,1n),400);
      await status(await reserveHeap(app.url,invalid,1n,[node]),400);
      await status(await fetch(`${app.url}/api/v0/epilogue/status?${new URLSearchParams({flow:invalid})}`),400);
    }
    await eventually(()=>basinBackup(name),v=>!!v&&v.milestone>=portableTip);
    const objects=(await committedObjects(s3,name,objectKeys.userFlows));
    assert(objects.some(o=>o.Key!.startsWith(`${objectKeys.userFlows}${canonical}/`)));
    assert(objects.some(o=>o.Key!.startsWith(`${objectKeys.userFlows}${longest.toLowerCase()}/`)));
    assert.deepEqual(Object.keys(await eventually(()=>flowRevisions(name),r=>Object.keys(r).length>=2)).sort(),[canonical,longest.toLowerCase()].sort());
    await stop(app.process);
    const restored=await server(name);assert.equal((await fullStatus(restored.url,mixed)).latest?.viewpoint,1n);await stop(restored.process);
    console.log("put of success: portable Flow IDs normalize across APIs and recovery, reject unsafe characters, and fit direct object keys at 160 characters");
  });
  assert.deepEqual(await epilogueStatus(writer.url,flowA),{latest:null,origin:null});
  await mismatch(await commit(writer.url,flowA,a,2n),1n);
  for (const kind of ["missing-details","missing-covers","null-covers","missing-leases","unnamed-leases","another-leases","duplicate-details","missing-flow","nul-flow","long-flow","missing-blob","duplicate-blob","unknown-part","legacy-part","unknown-details","decimal","number","negative","missing-viewpoint","missing-digest","missing-edges","hex-digest","array-digest","wrong-digest","short-digest","long-digest","malformed-json","duplicate-property","unescaped-flow","invalid-base64"]) {
    const data = form(flowA,a,1n);
    const details: Record<string,unknown> = {flow:flowA,viewpoint:1n,covers:0n,leases:null,sha384:sha384Bytes(a),edges:[]};
    if(kind==="missing-flow")delete details.flow;
    if(kind==="nul-flow")details.flow="x\0y";
    if(kind==="long-flow")details.flow="x".repeat(600);
    if(kind==="unknown-details")details.surprise=true;
    if(kind==="decimal")details.viewpoint="1";
    if(kind==="number")details.viewpoint=1;
    if(kind==="negative")details.viewpoint=-1n;
    if(kind==="missing-viewpoint")delete details.viewpoint;
    if(kind==="missing-digest")delete details.sha384;
    if(kind==="missing-edges")delete details.edges;
    if(kind==="missing-covers")delete details.covers;
    if(kind==="null-covers")details.covers=null;
    if(kind==="missing-leases")delete details.leases;
    if(kind==="unnamed-leases")details.leases=[new Uint8Array()];
    if(kind==="another-leases")details.leases=leases("another",new Uint8Array());
    if(kind==="hex-digest")details.sha384=sha384(a);
    if(kind==="array-digest")details.sha384=Array.from(sha384Bytes(a));
    if(kind==="wrong-digest")details.sha384=new Uint8Array(48).fill(255);
    if(kind==="short-digest")details.sha384=sha384Bytes(a).slice(1);
    if(kind==="long-digest")details.sha384=new Uint8Array([...sha384Bytes(a),0]);
    data.set("details",stringify(details));
    if(kind==="missing-details")data.delete("details");
    if(kind==="duplicate-details")data.append("details",data.get("details") as string);
    if(kind==="missing-blob")data.delete("blob");
    if(kind==="duplicate-blob")data.append("blob",new Blob([a]));
    if(kind==="unknown-part")data.append("surprise","value");
    if(kind==="legacy-part")data.append("flow",flowA);
    if(kind==="malformed-json")data.set("details","{");
    const wire = JSON.parse(stringify(details));
    if(kind==="duplicate-property")data.set("details",`{"flow":"f",${stringify(details).slice(1)}`);
    if(kind==="unescaped-flow") {wire.flow="0x1";data.set("details",JSON.stringify(wire))}
    if(kind==="invalid-base64") {wire.sha384="0*?";data.set("details",JSON.stringify(wire))}
    const expected = ["wrong-digest","short-digest","long-digest"].includes(kind)?422:400;
    await status(await fetch(`${writer.url}/api/v0/epilogue`,{method:"PUT",body:data}),expected);
  }
  // JSON0 accepts standard base64 too; multipart part ordering is immaterial.
  const alternate = new FormData();
  alternate.set("blob",new Blob([a]));
  const wire = JSON.parse(stringify({flow:flowA,viewpoint:2n,covers:0n,leases:null,sha384:sha384Bytes(a),edges:[]}));
  wire.sha384=`0%${Buffer.from(sha384Bytes(a)).toString("base64")}`;
  alternate.set("details",JSON.stringify(wire));
  await mismatch(await fetch(`${writer.url}/api/v0/epilogue`,{method:"PUT",body:alternate}),1n);
  await status(await fetch(`${writer.url}/epilogue`,{method:"PUT",body:form(flowA,a,1n)}),404);
  await status(await fetch(`${writer.url}/epilogue/status?flow=unversioned`),404);
  await status(await fetch(`${writer.url}/api/v0/epilogue/status`),400);
  await status(await fetch(`${writer.url}/api/v0/epilogue/status?flow=${"x".repeat(600)}`),400);
  await status(await fetch(`${writer.url}/api/v0/epilogue`,{method:"PUT"}),400);
  await status(await fetch(`${writer.url}/api/v0/epilogue`,{method:"POST"}),405);
  await status(await fetch(`${writer.url}/api/v0/epilogue/latest?flow=retired`),404);
  await status(await commit(writer.url,flowA,new Uint8Array(8*1024*1024),1n),413);
  const receipts = new Map<string,Map<bigint,Uint8Array>>();
  async function accepted(url: string, flow: string, blob: Uint8Array, v: bigint) {
    const r = await commit(url,flow,blob,v);
    const body = await r.text();
    assert.equal(r.status,201,body);
    assert.deepEqual(payload(parse<CommitResponse>(body)),{viewpoint:v});
    if(!receipts.has(flow))receipts.set(flow,new Map()); receipts.get(flow)!.set(v,blob);
  }
  await accepted(writer.url,flowA,a,1n);
  await mismatch(await commit(writer.url,flowA,bytes("replacement"),1n),2n);
  assert.deepEqual(await epilogueStatus(observer.url,flowA),{latest:{viewpoint:1n},origin:null},"running observer replays Timeline");
  assert.deepEqual(await epilogueStatus(observer.url,flowB),{latest:null,origin:null});
  await accepted(writer.url,flowB,new Uint8Array([0,255,128]),1n);
  await accepted(observer.url,flowB,new Uint8Array(),2n);
  await accepted(writer.url,flowA,bytes("independent Flow"),2n);
  assert.deepEqual(await epilogueStatus(writer.url,flowB),{latest:{viewpoint:2n},origin:null});

  const flows = ["red","blue","0","constructor"];
  const count = Number(process.env.STRESS_COMMITS ?? 1025);
  await Promise.all(flows.map(async(flow,i)=>{
    const n = Math.floor(count/flows.length)+(i<count%flows.length?1:0);
    if(n>0)receipts.set(flow,await stress(writer.url,flow,n,4));
  }));
  const total = [...receipts.values()].reduce((n,m)=>n+m.size,0);
  const keys=(await committedObjects(s3,b,objectKeys.timeline,{pageSize:137})).map(o=>o.Key!);
  const eventCount=keys.length;
  assert.deepEqual(keys,Array.from({length:eventCount},(_,i)=>key(BigInt(i+1))).sort());
  assert.deepEqual(keys,Array.from({length:eventCount},(_,i)=>key(BigInt(eventCount-i))),"keys list newest Milestones first");
  assert.equal(fromKey(keys[0]),BigInt(eventCount),"lowest key is the latest Milestone");
  const replayed=new Map<string,bigint>();
  const events=new Map<number,{payload:Uint8Array;edit:WalEdit;entries:ReturnType<typeof entriesAt>}>();
  let read=1;
  await Promise.all(Array.from({length:16},async()=>{
    while(read<=eventCount){
      const m=read++,payload=await get(b,BigInt(m));
      const edit=editsAt(payload).turso["default.turso"] as WalEdit;
      assert.equal(edit.version,"0.9.0-pre.1+032f5bb2c7e74107f7ef9b66d576312379000a88");
      assert.equal(edit.physical.format,"sqlite-wal/1");
      assert(edit.logical.header instanceof Uint8Array && edit.logical.header.length===56);
      assert.equal(edit.logical.frames.length,1);assert(edit.logical.frames[0] instanceof Uint8Array);
      assert.equal(edit.logical.base===null,m!==1);
      const entries=entriesAt(payload);assert(entries.length>0 && entries.length<=32);
      for(const {flow,marker} of entries){assert.equal(marker.sha384,sha384(marker.blob));assert.deepEqual(marker.blob,receipts.get(flow)?.get(BigInt(marker.viewpoint)));}
      events.set(m,{payload,edit,entries});
    }
  }));
  let parent:string|null=null;let image:Uint8Array=new Uint8Array();let seen=0;
  for(let m=1;m<=eventCount;m++){
    const {payload,edit,entries}=events.get(m)!;
    assert.equal(edit.physical.base,String(m-1));assert.equal(edit.physical.milestone,String(m));assert.equal(edit.physical.parent,parent);
    if(m===1){assert(edit.logical.base instanceof Uint8Array);image=new Uint8Array(edit.logical.base);assert.equal(edit.physical.base_sha384,sha384(image));}
    else assert.equal(edit.physical.base_sha384,null);
    image=ingestWal(image,edit.physical.segments);
    for(const {flow,marker} of entries){const vp=BigInt(marker.viewpoint);assert.equal(vp,(replayed.get(flow)??0n)+1n);replayed.set(flow,vp);seen++;}
    parent=entryDigest(payload);
  }
  assert.equal(seen,total);
  const database=`${artifacts}/typescript-recovered.turso`;writeFileSync(database,image);
  const inspector=spawn([`${root}/target/debug/examples/frame-fixture`,"--inspect",database],{cwd:root,stdout:"pipe",stderr:"inherit"});
  const materialized=await new Response(inspector.stdout).json() as {milestone:string;flows:Record<string,string>};
  assert.equal(await inspector.exited,0);assert.equal(materialized.milestone,String(eventCount));
  assert.deepEqual(materialized.flows,Object.fromEntries([...replayed].map(([flow,vp])=>[flow,String(vp)])));
  const all=await committedObjects(s3,b,objectKeys.userFlows);
  assert.deepEqual(all.map(o=>o.Key),[`${objectKeys.userFlows}unrelated/epilogue/0`],"background backup is disabled in this pipeline test");
  await stop(writer.process);
  const start=trace.length;
  writer=await server(b,traced.url);
  const startup=trace.slice(start);
  assert.equal(startup.filter(r=>r.method==="GET"&&r.url.searchParams.get("prefix")===objectKeys.timeline).length,1);
  assert.equal(startup.filter(r=>r.method==="GET"&&r.url.pathname.includes(`/${objectKeys.timeline}`)).length,eventCount,"replay the entire Timeline");
  for(const [flow,v] of replayed) assert.deepEqual(await epilogueStatus(writer.url,flow),{latest:{viewpoint:v},origin:null});
  assert(trace.some(r=>r.url.searchParams.get("prefix")===objectKeys.basinEpilogue),"read the Basin recovery anchor before writing");
  await accepted(writer.url,flowA,bytes("after recovery"),3n);
  await stop(writer.process);await stop(observer.process);
  passed("0zg2 turso reservoir", "N markers across N gapless Milestones; independent TS WAL ingestion, full replay, and minimum-key latest discovery");
  });

  for(let round=0;round<Number(process.env.RACE_ROUNDS??8);round++){
    await scenario("0zg1 timeline race", `real conditional Timeline races choose one winner; losers respond and exit (round=${round})`, async () => {
    const raceBucket=await bucket(); let armed=false,arrived=0;
    const gate=Promise.withResolvers<void>();
    const proxy=relay(async(r,response)=>{
      if(armed&&arrived<3&&r.method==="HEAD"&&new URL(r.url).pathname.endsWith(`/${key(1n)}`)){
        assert.equal(response.status,404);
        if(++arrived===3)gate.resolve(); await timeout(gate.promise);
      }
      return response;
    });
    const racers=await Promise.all(Array.from({length:3},()=>server(raceBucket,proxy.url)));
    armed=true;
    const payloads=racers.map((_,i)=>bytes(`round ${round}, server ${i}`));
    const responses=await Promise.all(racers.map((r,i)=>commit(r.url,"race",payloads[i],1n)));
    armed=false;
    assert.equal(responses.filter(r=>r.status===201).length,1);
    assert.equal(responses.filter(r=>r.status===503).length,2);
    const winner=responses.findIndex(r=>r.status===201);
    for(let i=0;i<racers.length;i++)if(i!==winner)assert.equal(await timeout(racers[i].process.exited),1);
    assert.deepEqual(markerAt(await get(raceBucket,1n),"race").blob,payloads[winner]);
    await status(await commit(racers[winner].url,"race",a,2n),201);
    await stop(racers[winner].process);await proxy.service.stop(true);
    });
  }
  passed("0zg1 timeline race", "real conditional Timeline races choose one winner; losers respond and exit");

  // A real HTTP batch preserves ordered markers, and no success or status
  // escapes while its S3 write is still blocked before storage.
  let modernRoot:Uint8Array|null=null;
  // Isolated scenario runs start without the two-batch scenario's root, so
  // build an equivalent four-marker batch on demand.
  async function ensureModernRoot():Promise<Uint8Array>{
    if(modernRoot)return modernRoot;
    const rootBucket=await bucket();
    const app=await server(rootBucket,undefined,{BASINSYNC_BATCH_MAX:"4",BASINSYNC_BATCH_WAIT_MS:"1000",RUST_LOG:"basinsync=debug"});
    const requests:Promise<Response>[]=[];
    for(let n=0;n<4;n++){
      const [pending]=await admit(app,()=>commit(app.url,"ordered-ok",bytes(`marker-${n}`),BigInt(n+1)));
      requests.push(pending);
    }
    for(const response of await Promise.all(requests))await status(response,201);
    modernRoot=await get(rootBucket,1n);await stop(app.process);
    return modernRoot;
  }
  for(const fail of [false,true]){
    await scenario("0zg2 turso reservoir", `two-batch real-route overlap, one ordered PUT, full-batch admission, durable status/mismatch barriers, and failed-publication recovery (fail=${fail})`, async () => {
    const batchBucket=await bucket();const gate=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();
    let puts=0,active=0,peak=0;
    const proxy=relay(async(request,response)=>{
      if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.timeline}`)){
        active--;if(fail){assert.equal(response.status,200);await response.arrayBuffer();return new Response("durable reply lost",{status:503});}
      }
      return response;
    },async request=>{if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.timeline}`)){puts++;active++;peak=Math.max(peak,active);entered.resolve();await gate.promise;}});
    const app=await server(batchBucket,proxy.url,{BASINSYNC_BATCH_MAX:"4",BASINSYNC_BATCH_WAIT_MS:"1000",RUST_LOG:"basinsync=debug"});
    const flow=`ordered-${fail?"lost":"ok"}`;let completed=0;
    const requests:Promise<Response>[]=[];
    for(let n=0;n<4;n++){
      const [pending]=await admit(app,()=>commit(app.url,flow,bytes(`marker-${n}`),BigInt(n+1)).then(r=>{completed++;return r}));
      requests.push(pending);
    }
    await timeout(entered.promise);
    assert.equal(completed,0);
    await assert.rejects(()=>get(batchBucket,1n),"batch is not stored yet");
    const [fifth]=await admit(app,()=>commit(app.url,flow,bytes("marker-4"),5n).then(r=>{completed++;return r}));
    requests.push(fifth);
    let statusFinished=false;
    const statusRequest=fetch(`${app.url}/api/v0/epilogue/status?flow=${flow}`).then(r=>{statusFinished=true;return r});
    await Bun.sleep(30);assert.equal(completed,0);assert.equal(statusFinished,false);
    gate.resolve();
    const results=await Promise.all(requests);
    for(let i=0;i<results.length;i++){
      const receipt=parse<CommitResponse|ApiError>(await results[i].clone().text());
      assert.equal(receipt.timelines.basin.milestone,fail?0n:(i<4?1n:2n),"stamp each batch only after its own publication");
      await status(results[i],fail?503:201);
    }
    assert.equal(peak,1,"Timeline uploads remain ordered");
    const stored=await get(batchBucket,1n),entries=entriesAt(stored);
    assert.deepEqual(entries.map(e=>e.marker.viewpoint),["1","2","3","4"]);
    assert.deepEqual(entries.map(e=>new TextDecoder().decode(e.marker.blob)),["marker-0","marker-1","marker-2","marker-3"]);
    if(fail){
      await status(await statusRequest,503);
      assert.equal(await timeout(app.process.exited),1);assert.equal(puts,1,"queued batch never uploads after failure");
      const restored=await server(batchBucket);
      assert.deepEqual(await epilogueStatus(restored.url,flow),{latest:{viewpoint:4n},origin:null});
      await status(await commit(restored.url,flow,a,5n),201);await stop(restored.process);
    }else{
      assert.equal((await statusRequest).status,200);
      assert.equal(puts,2,"batch count limit splits the fifth request");
      assert.deepEqual(entriesAt(await get(batchBucket,2n)).map(e=>e.marker.viewpoint),["5"]);
      modernRoot=stored;await stop(app.process);
      const restored=await server(batchBucket);
      assert.deepEqual(await epilogueStatus(restored.url,flow),{latest:{viewpoint:5n},origin:null});await stop(restored.process);
    }
    await proxy.service.stop(true);
    });
  }
  // Preparation advances one batch ahead; failed publication discards it.
  for(const fault of ["none","before","after"]){
    await scenario("0zg2 turso reservoir", `two-batch real-route overlap, one ordered PUT, full-batch admission, durable status/mismatch barriers, and failed-publication recovery (fault=${fault})`, async () => {
    const pipelineBucket=await bucket();const gate=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();
    let puts=0,active=0,peak=0,completed=0;
    const proxy=relay(async(request,response)=>{
      if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.timeline}`)){
        active--;if(fault==="after"){assert.equal(response.status,200);await response.arrayBuffer();return new Response("durable reply lost",{status:503});}
      }
      return response;
    },async request=>{if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.timeline}`)){
      puts++;active++;peak=Math.max(peak,active);
      if(puts===1){entered.resolve();await gate.promise;}
      if(fault==="before"){active--;return new Response("not stored",{status:503});}
    }});
    const app=await server(pipelineBucket,proxy.url,{BASINSYNC_BATCH_MAX:"1",BASINSYNC_BATCH_WAIT_MS:"0",RUST_LOG:"basinsync=debug"});
    const flow=`pipeline-${fault}`;
    const requests=[commit(app.url,flow,a,1n).then(r=>{completed++;return r})];
    await timeout(entered.promise);
    requests.push(commit(app.url,flow,a,2n).then(r=>{completed++;return r}));await reach(app,"batches",2);
    const [third]=await admit(app,()=>commit(app.url,flow,a,3n).then(r=>{completed++;return r}));requests.push(third);
    let statusDone=false;const latest=fetch(`${app.url}/api/v0/epilogue/status?flow=${flow}`).then(value=>{statusDone=true;return value;});
    await Bun.sleep(30);
    assert.equal(puts,1);assert.equal(completed,0);assert.equal(statusDone,false);
    assert.equal((await progress(app)).batches,2,"only two batches may prepare ahead of the publication gate");
    await assert.rejects(()=>get(pipelineBucket,2n));
    gate.resolve();
    const results=await Promise.all(requests);
    for(let i=0;i<results.length;i++){
      const receipt=parse<CommitResponse|ApiError>(await results[i].clone().text());
      assert.equal(receipt.timelines.basin.milestone,fault==="none"?BigInt(i+1):0n,"never report a speculative or uncertain batch as durable");
      await status(results[i],fault==="none"?201:503);
    }
    assert.equal(peak,1,"only one conditional publication may be active");
    if(fault==="none"){
      assert.deepEqual(positions(parse(await (await latest).text())),{latest:{viewpoint:3n},origin:null});assert.equal(puts,3);
      for(let n=1;n<=3;n++)assert.equal(markerAt(await get(pipelineBucket,BigInt(n)),flow).viewpoint,String(n));
      await stop(app.process);
    }else{
      await status(await latest,503);assert.equal(puts,1);assert.equal(await timeout(app.process.exited),1);
      const restored=await server(pipelineBucket);
      assert.deepEqual(await epilogueStatus(restored.url,flow),{latest:fault==="after"?{viewpoint:1n}:null,origin:null});
      await status(await commit(restored.url,flow,a,fault==="after"?2n:1n),201);await stop(restored.process);
    }
    await proxy.service.stop(true);
    });
  }
  for(const fail of [false,true]){
    await scenario("0zg2 turso reservoir", `two-batch real-route overlap, one ordered PUT, full-batch admission, durable status/mismatch barriers, and failed-publication recovery (fail=${fail})`, async () => {
    const mismatchBucket=await bucket();const second=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();
    let puts=0;
    const proxy=relay(async(request,response)=>{
      if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.timeline}`)&&puts===2&&fail){await response.arrayBuffer();return new Response("second reply lost",{status:503});}
      return response;
    },async request=>{if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.timeline}`)&&++puts===2){entered.resolve();await second.promise;}});
    const app=await server(mismatchBucket,proxy.url,{BASINSYNC_BATCH_MAX:"1",BASINSYNC_BATCH_WAIT_MS:"0",RUST_LOG:"basinsync=debug"});
    await status(await commit(app.url,"deferred-mismatch",a,1n),201);
    const next=commit(app.url,"deferred-mismatch",a,2n);await timeout(entered.promise);
    let conflictDone=false;const conflict=commit(app.url,"deferred-mismatch",a,1n).then(r=>{conflictDone=true;return r});
    await reach(app,"prepared",3);
    let statusDone=false;const latest=fetch(`${app.url}/api/v0/epilogue/status?flow=deferred-mismatch`).then(r=>{statusDone=true;return r});
    await Bun.sleep(30);assert.equal(conflictDone,false);assert.equal(statusDone,false);
    second.resolve();await status(await next,fail?503:201);
    if(fail){await status(await conflict,503);await status(await latest,503);assert.equal(await timeout(app.process.exited),1);}
    else{await mismatch(await conflict,3n);assert.deepEqual(positions(parse(await (await latest).text())),{latest:{viewpoint:2n},origin:null});await stop(app.process);}
    assert.equal(puts,2,"mismatch-only work must not create an event");await proxy.service.stop(true);
    });
  }
  await scenario("0zg2 turso reservoir", "two-batch real-route overlap, one ordered PUT, full-batch admission, durable status/mismatch barriers, and failed-publication recovery", async () => {
    const full=await bucket();const gate=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();let puts=0;
    const proxy=relay((_r,response)=>response,async r=>{if(r.method==="PUT"&&new URL(r.url).pathname.includes(`/${objectKeys.timeline}`)&&++puts===1){entered.resolve();await gate.promise;}});
    const app=await server(full,proxy.url,{BASINSYNC_BATCH_WAIT_MS:"1000",RUST_LOG:"basinsync=debug"});
    const first=Array.from({length:32},(_,n)=>commit(app.url,`full-${n}`,a,1n));await timeout(entered.promise);
    const next=Array.from({length:32},(_,n)=>commit(app.url,`full-${n+32}`,a,1n));await reach(app,"batches",2);
    assert.equal(puts,1);gate.resolve();for(const result of await Promise.all([...first,...next]))await status(result,201);
    assert.equal(entriesAt(await get(full,1n)).length,32);assert.equal(entriesAt(await get(full,2n)).length,32);
    await stop(app.process);await proxy.service.stop(true);
  });
  // Byte bounds flush a batch before accepting another large request.
  await scenario("0zg2 turso reservoir", "real-route ordered batches, durable status, count/byte bounds, slow bodies, disconnects, queued failure rejection, and WAL startup integrity (1/3)", async () => {
    const limited=await bucket();const app=await server(limited,endpoint,{BASINSYNC_BATCH_MAX:"32",BASINSYNC_BATCH_WAIT_MS:"1000",RUST_LOG:"basinsync=debug"});
    const large=new Uint8Array(5*1024*1024).fill(123);
    const [first]=await admit(app,()=>commit(app.url,"large-a",large,1n));
    const [second]=await admit(app,()=>commit(app.url,"large-b",large,1n));
    await status(await first,201);await status(await second,201);
    assert.equal(entriesAt(await get(limited,1n)).length,1);assert.equal(entriesAt(await get(limited,2n)).length,1);
    await stop(app.process);
  });
  // Slow form bodies consume admission slots, never the worker's status queue.
  await scenario("0zg2 turso reservoir", "real-route ordered batches, durable status, count/byte bounds, slow bodies, disconnects, queued failure rejection, and WAL startup integrity (2/3)", async () => {
    const idle=await bucket(),app=await server(idle);const port=Number(new URL(app.url).port);
    const sockets=await Promise.all(Array.from({length:64},()=>new Promise<ReturnType<typeof createConnection>>((yes,no)=>{
      const socket=createConnection({host:"127.0.0.1",port},()=>{socket.write(`PUT /api/v0/epilogue HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nContent-Type: multipart/form-data; boundary=x\r\nContent-Length: 1024\r\n\r\n`);yes(socket)});socket.once("error",no);
    })));
    try{await Bun.sleep(30);assert.deepEqual(await timeout(epilogueStatus(app.url,"idle"),3000),{latest:null,origin:null})}finally{for(const socket of sockets)socket.destroy()}
    await status(await commit(app.url,"idle",a,1n),201);await stop(app.process);
  });
  // Dropping an HTTP caller after admission does not cancel its owned batch.
  await scenario("0zg2 turso reservoir", "real-route ordered batches, durable status, count/byte bounds, slow bodies, disconnects, queued failure rejection, and WAL startup integrity (3/3)", async () => {
    const disconnected=await bucket(),gate=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();
    const proxy=relay((_r,response)=>response,async r=>{if(r.method==="PUT"&&new URL(r.url).pathname.includes(`/${objectKeys.timeline}`)){entered.resolve();await gate.promise}});
    const app=await server(disconnected,proxy.url,{BASINSYNC_BATCH_MAX:"1",RUST_LOG:"basinsync=debug"});
    const abort=new AbortController();
    const [request]=await admit(app,()=>fetch(`${app.url}/api/v0/epilogue`,{method:"PUT",body:form("disconnected",a,1n),signal:abort.signal}));
    await timeout(entered.promise);abort.abort();await assert.rejects(request);gate.resolve();
    assert.deepEqual(await epilogueStatus(app.url,"disconnected"),{latest:{viewpoint:1n},origin:null});
    await status(await commit(app.url,"disconnected",a,2n),201);await stop(app.process);await proxy.service.stop(true);
  });
  for(const fault of ["version","format","parent","bootstrap","wal","logical","command-order"]){
    await scenario("0zg2 turso reservoir", `JS-to-Rust replay, malformed-event rejection, and ambiguous Timeline PUT recovery without retries (fault=${fault})`, async () => {
    const vector=eventTuples(await ensureModernRoot()) as any[];
    const edit=vector.at(-1)[3].turso["default.turso"];
    if(fault==="version")edit.version="incompatible";
    if(fault==="format")edit.physical.format="unknown";
    if(fault==="parent")edit.physical.parent="00".repeat(48);
    if(fault==="bootstrap")edit.physical.base_sha384="00".repeat(48);
    if(fault==="wal")edit.physical.segments[0][56]^=1;
    if(fault==="logical")edit.logical.frames[0][0]^=1;
    if(fault==="command-order")vector.reverse();
    const fixture=await bucket();await seed(fixture,1n,encodeTuples(vector));await badStartup(fixture);
    });
  }

  // Capture real Turso frames, then re-encode their event independently in JS.
  // Legacy single-tuple events (`{markers, updates}` with physical pages) predate
  // the documented layout, and only this repository's server reads them.
  if(!Bun.env.BASINSYNC_SERVER){
  await scenario("0zg2 turso reservoir", "legacy single-tuple event replay and malformed legacy events", async () => {
  const fixture=await bucket();
  const markers = {[flowA]:marker(a),[flowB]:marker(new Uint8Array())};
  const captured = spawn([`${root}/target/debug/examples/frame-fixture`], {cwd:root, stdin:"pipe", stdout:"pipe", stderr:"inherit"});
  captured.stdin.write(JSON.stringify(markers, (_key, value) => value instanceof Uint8Array ? Array.from(value) : value));
  captured.stdin.end();
  const capturedBytes = new Uint8Array(await new Response(captured.stdout).arrayBuffer());
  assert.equal(await captured.exited, 0);
  const validEvent = encodeEvent(markers, legacyEditsAt(capturedBytes));
  await seed(fixture,1n,validEvent);
  const restored=await server(fixture);
  assert.deepEqual(await epilogueStatus(restored.url,flowA),{latest:{viewpoint:1n},origin:null});
  assert.deepEqual(await epilogueStatus(restored.url,flowB),{latest:{viewpoint:1n},origin:null});
  await status(await commit(restored.url,flowA,a,1n<<128n),409);
  await status(await commit(restored.url,flowA,a,2n),201);
  await stop(restored.process);
  const invalid: (()=>Promise<string>)[] = [
    ...["physical-byte", "base-hash", "missing-page", "missing-edit", "wrong-state", "logical-byte", "wrong-version", "missing-version"].map(fault=>async()=>{
      const event = toObject(validEvent) as any;
      const body = event[0][3];
      const edit = body.updates.turso["default.turso"];
      if (fault === "wrong-version") edit.version = "incompatible";
      if (fault === "missing-version") delete edit.version;
      if (fault === "physical-byte") edit.physical.pages[0].data[0] ^= 1;
      if (fault === "base-hash") edit.physical.before = "00".repeat(48);
      if (fault === "missing-page") edit.physical.pages.pop();
      if (fault === "missing-edit") delete body.updates;
      if (fault === "wrong-state") body.markers[flowA].viewpoint = "2";
      if (fault === "logical-byte") edit.logical.frames[0][0] ^= 1;
      const b = await bucket(); await seed(b, 1n, extensionEncode(event)); return b;
    }),
  ];
  for(const fixture of invalid)await badStartup(await fixture());
  });
  }
  // Malformed documented events stop startup; an ambiguous Timeline PUT is
  // recovered from the bucket, never retried.
  await scenario("0zg2 turso reservoir", "JS-to-Rust replay, malformed-event rejection, and ambiguous Timeline PUT recovery without retries", async () => {
  const modern=await ensureModernRoot();
  const mutated=(change:(tuples:any[])=>void)=>{const tuples=eventTuples(modern) as any[];change(tuples);return encodeTuples(tuples);};
  const first=(tuples:any[])=>tuples[0][3].markers["ordered-ok"];
  const invalid: (()=>Promise<string>)[] = [
    async()=>{const b=await bucket();wrote.push(b);await s3.send(new PutObjectCommand({Bucket:b,Key:`${objectKeys.timeline}0`,Body:a}));return b},
    async()=>{const b=await bucket();await seed(b,2n,modern);return b},
    async()=>{const b=await bucket();await seed(b,1n,mutated(t=>{first(t).sha384="00".repeat(48);}));return b},
    async()=>{const b=await bucket();await seed(b,1n,mutated(t=>{first(t).viewpoint="18446744073709551616";}));return b},
    async()=>{const b=await bucket();await seed(b,1n,flexEncode([["wrong","command",{}]]));return b},
    ...["#species", Symbol.for("species"), Symbol.iterator, new TextEncoder().encode("#species"),
      Array.from(new TextEncoder().encode("#species")),
    ].map(tag=>async()=>{const b=await bucket();await seed(b,1n,mutated(t=>{t[0][0]=tag;}));return b}),
  ];
  for(const fixture of invalid)await badStartup(await fixture());

  const uncertain=await bucket();let puts=0;
  const faulty=relay(async(r,response)=>{
    if(r.method==="PUT"&&new URL(r.url).pathname.includes(`/${objectKeys.timeline}`)&&new URL(r.url).pathname.includes(`/${objectKeys.timeline}`)) {puts++;assert.equal(response.status,200);await response.arrayBuffer();return new Response("lost durable reply",{status:503})}
    return response;
  });
  const failed=await server(uncertain,faulty.url);
  await status(await commit(failed.url,"f",a,1n),503);
  assert.equal(await timeout(failed.process.exited),1);assert.equal(puts,1);
  const recovered=await server(uncertain);
  assert.deepEqual(await epilogueStatus(recovered.url,"f"),{latest:{viewpoint:1n},origin:null});
  await status(await commit(recovered.url,"f",a,2n),201);
  await stop(recovered.process);
  });
  // Paired database backup graphs, blocked image uploads, root interruption,
  // immutable prefix reconstruction, and graph-only recovery are exercised in
  // kernel-backup-integration.ts. UserSpace behavior below uses the same roots.
  // A GET capability exposes precisely one marker, even while its event also
  // contains other Flows, older markers, and database pages.
  await scenario("0zg3 backup recovery", "signed blob-only Range capabilities, empty markers, downstream URL reuse, persistent locations, and snapshot-plus-suffix recovery", async () => {
    const b=await bucket();
    const app=await server(b,endpoint,{BASINSYNC_BATCH_MAX:"4",BASINSYNC_BATCH_WAIT_MS:"1000",RUST_LOG:"basinsync=debug"});
    const target=new Uint8Array(65536);for(let n=0;n<target.length;n++)target[n]=n%251;
    const inputs:[string,Uint8Array,bigint][]=[["public",bytes("old public marker"),1n],["private",bytes("PRIVATE: must never escape through the public capability"),1n],["public",target,2n],["empty",new Uint8Array(),1n]];
    const requests:Promise<Response>[]=[];for(const [flow,blob,vp] of inputs){const [pending]=await admit(app,()=>commit(app.url,flow,blob,vp));requests.push(pending);}
    for(const response of await Promise.all(requests))await status(response,201);
    const stored=await get(b,1n),ranges=rangesAt(stored),range=ranges.find(r=>r.flow==="public"&&r.marker.viewpoint==="2")!;
    await assertManifestRange(b,1n,stored);
    let eventEnd=stored.length,skipped=0,outerBytes:Uint8Array;
    for(;;){
      const footer=await s3.send(new GetObjectCommand({Bucket:b,Key:key(1n),Range:`bytes=${eventEnd-8}-${eventEnd-1}`}));
      outerBytes=await footer.Body!.transformToByteArray();assert.equal(outerBytes.length,8);
      if(outerBytes[4]>>5!==6)break;
      const length=new DataView(outerBytes.buffer,outerBytes.byteOffset,8).getUint32(0,true),alignment=2**(outerBytes[4]&31);
      eventEnd-=Math.ceil((length+16)/alignment)*alignment;skipped++;
    }
    assert.equal(outerBytes[4]>>5,4);
    const messageLength=new DataView(outerBytes.buffer,outerBytes.byteOffset,8).getUint32(0,true);
    const outerAlignment=2**(outerBytes[4]&31),outerSpan=Math.ceil((messageLength+16)/outerAlignment)*outerAlignment;
    assert.equal(outerAlignment,8);
    let end=eventEnd-outerSpan+8+messageLength,query:any[];
    for(;;){
      const footer=await s3.send(new GetObjectCommand({Bucket:b,Key:key(1n),Range:`bytes=${end-8}-${end-1}`}));
      const tailBytes=await footer.Body!.transformToByteArray();assert.equal(tailBytes.length,8);
      const contentLength=new DataView(tailBytes.buffer,tailBytes.byteOffset,tailBytes.byteLength).getUint32(0,true);
      const alignment=2**(tailBytes[4]&31);assert.equal(alignment,8);
      const span=Math.ceil((contentLength+16)/alignment)*alignment;
      if(tailBytes[4]>>5===6){end-=span;skipped++;continue;}
      const last=await s3.send(new GetObjectCommand({Bucket:b,Key:key(1n),Range:`bytes=${end-span}-${end-1}`}));
      const manifestBytes=await last.Body!.transformToByteArray(),manifest=previousEnvelope(manifestBytes,manifestBytes.length);
      query=toObject(new Uint8Array(manifest.content)) as any[];break;
    }
    assert.equal(skipped,0,"servers append no margins");assert.equal(query[2],"sts/0/databasin/rangemanifest");
    const frames=commandFrames(stored);for(const frame of frames){assert.equal(frame.start%8,0);assert.equal(frame.end%8,0);}
    assert.deepEqual(Object.keys(query[3].envelopes),frames.slice(0,-1).map(e=>lex(BigInt(e.end-8))));
    const current=(await fullStatus(app.url,"public")).latest!;
    assert.equal(current.viewpoint,2n);assert.equal(current.length,target.length);
    assert.equal(current.headers?.Range,`bytes=${range.offset}-${range.offset+range.length-1}`);
    assert.equal(new URL(current.url!).searchParams.get("X-Amz-SignedHeaders"),"host;if-match;range");
    assert.deepEqual(await latestBlob(current),target);
    assert.equal(current.headers?.["If-Match"],"*");
    const direct=await fetch(current.url!,{headers:current.headers});assert.equal(direct.status,206);
    assert.equal(direct.headers.get("content-range"),`bytes ${range.offset}-${range.offset+range.length-1}/${stored.length}`);await direct.arrayBuffer();
    const alteredHeaders:(Record<string,string>|undefined)[]=[undefined,{"If-Match":"*"},{Range:current.headers!.Range},{...current.headers,"If-Match":"\"different\""},{...current.headers,Range:`bytes=0-${stored.length-1}`},{...current.headers,Range:`bytes=${range.offset}-${range.offset}`},{...current.headers,Range:`bytes=${range.offset}-${range.offset+range.length-1},0-7`}];
    for(const headers of alteredHeaders){
      const refused=await fetch(current.url!,{headers});assert(refused.status>=400,"an omitted, changed, or expanded Range must fail authentication");
      const body=await refused.text();assert(!body.includes("PRIVATE:"));
    }
    const empty=(await fullStatus(app.url,"empty")).latest!;assert.equal(empty.length,0);assert(!("url" in empty));assert.deepEqual(await latestBlob(empty),new Uint8Array());
    await stop(app.process);
    const restarted=await server(b);assert.deepEqual(await latestBlob((await fullStatus(restarted.url,"public")).latest!),target);await stop(restarted.process);
    // Hold downstream copying: the URL must stay range-bound until the exact
    // marker is stored, then it uses the message range in the Flow's envelope.
    const gate=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();
    const proxy=relay((_,response)=>response,async request=>{if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.userFlows}`)){entered.resolve();await gate.promise;}});
    const copying=await server(b,proxy.url,{BASINSYNC_BACKUP_INTERVAL_MS:"10"});await timeout(entered.promise);
    assert.deepEqual(await latestBlob((await fullStatus(copying.url,"public")).latest!),target);
    gate.resolve();
    await eventually(()=>flowBlob(b,"public",2n),blob=>blob!==null);
    const complete=await eventually(()=>fullStatus(copying.url,"public"),s=>!!s.latest?.url&&new URL(s.latest.url).pathname.includes(`/${objectKeys.userFlows}`));
    assert(new URL(complete.latest!.url!).pathname.endsWith(`/${await flowKey(b,"public",2n)}`));
    assert.deepEqual(complete.latest!.headers,{"If-Match":"*",Range:`bytes=8-${8+target.length-1}`});assert.deepEqual(await latestBlob(complete.latest!),target);
    assert.equal(new URL(complete.latest!.url!).searchParams.get("X-Amz-SignedHeaders"),"host;if-match;range");
    const unguarded=await fetch(complete.latest!.url!);assert(unguarded.status>=400,"a missing signed condition must fail authentication");await unguarded.arrayBuffer();
    assert(!("url" in (await fullStatus(copying.url,"empty")).latest!));
    const checkpoint=await eventually(()=>basinBackup(b),cp=>cp?.milestone===1n);assert(checkpoint);
    const path=`${artifacts}/ranges-backup.turso`;writeFileSync(path,checkpoint.blob);
    for(const item of ranges){
      const inspect=spawn([`${root}/target/debug/examples/frame-fixture`,"--locate",path,item.flow,item.marker.viewpoint],{cwd:root,stdout:"pipe",stderr:"inherit"});
      const row=await new Response(inspect.stdout).json();assert.equal(await inspect.exited,0);
      assert.deepEqual(row,{upstream:lex(1n),downstream:lex(BigInt(item.marker.viewpoint)),offset:item.offset,length:item.length,sha384:item.marker.sha384});
    }
    await stop(copying.process);
    const tail=await server(b);await status(await commit(tail.url,"public",bytes("after checkpoint"),3n),201);await stop(tail.process);
    const anchored=await server(b);const latest=(await fullStatus(anchored.url,"public")).latest!;
    assert.equal(latest.viewpoint,3n);assert(new URL(latest.url!).pathname.includes(`/${objectKeys.timeline}`));assert.deepEqual(await latestBlob(latest),bytes("after checkpoint"));await stop(anchored.process);
  });
  // Current observers need no LIST; a positive successor probe discovers the
  // Basin anchor before replay. Flow marker selection never lists its Epilogue.
  await scenario("0zg3 backup recovery", "latest-only status probes successors, discovers newer snapshots only when behind, and never lists Flow Epilogues", async () => {
    const b=await bucket(),reads:{method:string;url:URL}[]=[];
    const proxy=relay((request,response)=>{reads.push({method:request.method,url:new URL(request.url)});return response;});
    const observer=await server(b,proxy.url);
    async function checkedStatus(flow:string,advanced=false){
      reads.length=0;
      const state=await fullStatus(observer.url,flow);
      const lists=reads.filter(r=>r.url.searchParams.has("list-type"));
      assert(!lists.some(r=>r.url.searchParams.get("prefix")?.startsWith(objectKeys.userFlows)),"never list a Flow Epilogue");
      if(advanced){
        assert(lists.some(r=>r.url.searchParams.get("prefix")===objectKeys.basinEpilogue),"discover the latest Basin anchor after a positive probe");
        assert.equal(reads[0].method,"HEAD");assert(reads[0].url.pathname.includes(`/${objectKeys.timeline}`));
      }else assert.equal(lists.length,0,"an absent successor avoids all LIST operations");
      return payload(state);
    }
    assert.deepEqual(await checkedStatus("absent"),{latest:null,origin:null});
    const writer=await server(b);
    await status(await commit(writer.url,"known",a,1n),201);
    assert.deepEqual(await latestBlob((await checkedStatus("known",true)).latest!),a);
    await status(await commit(writer.url,"known",bytes("next"),2n),201);
    await status(await commit(writer.url,"empty",new Uint8Array(),1n),201);
    const pending=(await checkedStatus("known",true)).latest!;
    assert.equal(pending.viewpoint,2n);assert(pending.headers?.Range);
    assert.deepEqual(await latestBlob(pending),bytes("next"));
    assert.deepEqual(await checkedStatus("empty"),{latest:{viewpoint:1n,covers:0n,length:0},origin:null});
    // Leave this observer behind a newer snapshot, then evict the events it covers.
    await status(await commit(writer.url,"known",bytes("third"),3n),201);
    await status(await commit(writer.url,"known",bytes("fourth"),4n),201);
    await stop(writer.process);
    const copying=await server(b,endpoint,{BASINSYNC_BACKUP_INTERVAL_MS:"10"});
    const cp=await eventually(()=>basinBackup(b),cp=>cp?.milestone===5n);assert(cp);
    await stop(copying.process); // Settle maintenance before testing the absent-successor fast path.
    assert.deepEqual(await flowBlob(b,"known",4n),bytes("fourth"));
    // Eviction retires covered positions as tombstones.
    for(const object of (await committedObjects(s3,b,objectKeys.timeline)))if(fromKey(object.Key!)<=cp.milestone)await s3.send(new PutObjectCommand({Bucket:b,Key:object.Key!,Body:new Uint8Array([0xde,0xad])}));
    const suffixWriter=await server(b);
    const stored=(await checkedStatus("known",true)).latest!;
    assert.equal(stored.viewpoint,4n);assert.deepEqual(stored.headers,{"If-Match":"*",Range:"bytes=8-13"});
    assert.deepEqual(await latestBlob(stored),bytes("fourth"));
    assert.deepEqual((await checkedStatus("known")).latest?.headers,{"If-Match":"*",Range:"bytes=8-13"});
    await status(await commit(suffixWriter.url,"known",bytes("suffix"),5n),201);
    const suffix=(await checkedStatus("known",true)).latest!;
    assert.equal(suffix.viewpoint,5n);assert.deepEqual(await latestBlob(suffix),bytes("suffix"));
    assert.deepEqual(await checkedStatus("absent"),{latest:null,origin:null});
    await stop(suffixWriter.process);await stop(observer.process);
  });
  // Probe freshness is Basin-wide; status cache hits never extend the window.
  await scenario("0zg1 timeline race", "bounded probe freshness, causal-reverse detection across instances, and durable response positions for writes, status, and errors", async () => {
    const b=await bucket(),reads:{method:string;url:URL}[]=[];
    const proxy=relay((request,response)=>{reads.push({method:request.method,url:new URL(request.url)});return response;});
    const observer=await server(b,proxy.url,{BASINSYNC_STATUS_PROBE_MAX_AGE_MS:"3000"});
    const writer=await server(b);
    function probes(){return reads.filter(r=>r.method==="HEAD"&&r.url.pathname.includes(`/${objectKeys.timeline}`));}
    reads.length=0;
    const initial=await fullStatus(observer.url,"external");
    assert.equal(initial.timelines.basin.milestone,0n);assert.deepEqual(payload(initial),{latest:null,origin:null});
    assert.equal(probes().length,1,"first status probes immediately");
    const written=await commit(writer.url,"external",a,1n);
    const receipt=parse<CommitResponse>(await written.clone().text());
    assert.equal(receipt.timelines.basin.milestone,1n);await status(written,201);
    reads.length=0;
    const stale=await fullStatus(observer.url,"external");
    assert.deepEqual(payload(stale),{latest:null,origin:null});
    assert(stale.timelines.basin.milestone<receipt.timelines.basin.milestone,"a different instance exposes its older causal prefix");
    assert.deepEqual(payload(await fullStatus(observer.url,"another-flow")),{latest:null,origin:null});
    assert.equal(reads.length,0,"all Flows reuse the recent Basin check");
    await Bun.sleep(1600);
    assert.deepEqual(payload(await fullStatus(observer.url,"external")),{latest:null,origin:null});
    assert.equal(reads.length,0,"cache hits do not probe");
    await Bun.sleep(1600);
    const refreshed=await fullStatus(observer.url,"external");
    assert.equal(refreshed.timelines.basin.milestone,1n);
    const caughtUp=refreshed.latest!;
    assert.equal(caughtUp.viewpoint,1n);assert(probes().length>0,"expiry probes and refreshes despite intervening cache hits");
    assert.deepEqual(await latestBlob(caughtUp),a);
    await status(await commit(writer.url,"external",bytes("external next"),2n),201);
    // A write must refresh even while status would accept the old check.
    reads.length=0;
    const localWrite=await commit(observer.url,"local",a,1n);
    assert.equal(parse<CommitResponse>(await localWrite.clone().text()).timelines.basin.milestone,3n);
    await status(localWrite,201);
    assert(reads.some(r=>r.url.searchParams.get("prefix")===objectKeys.basinEpilogue),"writes always discover the Basin anchor");
    reads.length=0;
    const local=await fullStatus(observer.url,"local");
    assert.equal(local.timelines.basin.milestone,3n);
    assert.equal(local.latest?.viewpoint,1n,"own acknowledged writes remain visible");
    assert.equal((await fullStatus(observer.url,"external")).latest?.viewpoint,2n,"write refresh also advances status state");
    assert.equal(probes().length,0,"a successful write refresh renews the check");
    const conflict=await commit(observer.url,"local",a,1n);
    assert.equal(parse<ViewpointMismatch>(await conflict.clone().text()).timelines.basin.milestone,3n);
    await mismatch(conflict,2n);
    const invalid=await fetch(`${observer.url}/api/v0/epilogue/status`);
    assert.equal(parse<ApiError>(await invalid.clone().text()).timelines.basin.milestone,3n);
    await status(invalid,400);
    await stop(writer.process);await stop(observer.process);
  });
  // Sequence HEADs carry If-Match: *. Exercise both missing-key responses and failures that must not look absent.
  for(const mode of ["native","missing-412","denied","unavailable"]){
    await scenario("0zg1 timeline race", `conditional reads, 412/404 absence compatibility, and fail-closed authorization/service errors (mode=${mode})`, async () => {
    const b=await bucket();let present=0,absent=0;
    const proxy=relay((request,response)=>{
      const url=new URL(request.url),object=url.pathname.split("/").slice(2).join("/");
      if(object&&["GET","HEAD"].includes(request.method))assert.equal(request.headers.get("if-match"),"*");
      if(request.method!=="HEAD"||!object)return response;
      const probe=url.pathname.includes(`/${objectKeys.timeline}`);
      if(probe){
        assert.equal(request.headers.get("if-none-match"),null,"no validator is required to differ from anything");
        if(mode==="denied")return new Response(null,{status:403});
        if(mode==="unavailable")return new Response(null,{status:500});
        if(response.status===200)present++;
      }
      if(response.status===404){absent++;if(mode==="missing-412")return new Response(null,{status:412});}
      return response;
    });
    if(mode==="denied"||mode==="unavailable"){
      // A failed read must stop the server, whether recovery or the first status probe makes it.
      const address=`127.0.0.1:${await freePort()}`,p=serverProcess(b,proxy.url,address,{}),url=`http://${address}`;
      let exited=false;p.exited.then(()=>{exited=true;});
      const answered=await (async()=>{while(!exited){try{return await fetch(`${url}/api/v0/epilogue/status?flow=conditional`);}catch{await Bun.sleep(50);}}return null;})();
      if(answered)await status(answered,503);
      assert.equal(await timeout(p.exited),1);return;
    }
    const observer=await server(b,proxy.url);
    const initial=await fetch(`${observer.url}/api/v0/epilogue/status?flow=conditional`);
    await status(initial,200);
    const writer=await server(b);await status(await commit(writer.url,"conditional",a,1n),201);
    const found=await fullStatus(observer.url,"conditional");
    assert.equal(found.latest?.viewpoint,1n);assert.deepEqual(await latestBlob(found.latest!),a);
    assert(present>0&&absent>0,"exercise both branches of conditional existence search");
    await stop(writer.process);await stop(observer.process);
    });
  }
  passed("0zg1 timeline race", "conditional reads, 412/404 absence compatibility, and fail-closed authorization/service errors");
  // Heap staging journals derived identifiers, never authentication material.
  await scenario("0zg3 shallow heap", "shallow heap reservations, partial errors, length-bound first-writer uploads, both generations, retries, Viewpoint checks, snapshots, service limits, and no persisted tokens", async () => {
    const b=await bucket(),stateDir=`${artifacts}/heap-state`;
    const app=await server(b,endpoint,{BASINSYNC_SCRATCH_DIR:stateDir});
    const flow="0x-staging",secret=bytes("client-only-heap-secret-44b5317c76db0c09"),emptySecret=bytes("client-only-empty-node-secret-d9a812f"),oversize=bytes("oversized-client-token-"+"x".repeat(64));
    const id=(token:Uint8Array,length=7)=>`n-${lex(-1n)}/v.${lex(0n)}/t.${lex(BigInt(token.length))}/d_${sha384(token)}/b.${lex(BigInt(length))}`;
    const owner=(f:string,v:bigint)=>`_a_${f}/v.${lex(0n)}/e.${lex(v)}`;
    const node=(token=secret,length=7):HeapNode=>({auth:[0,0,token],length,edges:[]});
    async function reserved(response:Response){await status(response.clone(),200);return parse<HeapResponse>(await response.text());}
    async function inspectHeap(image:Uint8Array,token:Uint8Array,f=flow,v=2n){
      const path=`${artifacts}/heap-inspect.turso`;writeFileSync(path,image);
      const result=spawn([`${root}/target/debug/examples/frame-fixture`,"--heap",path,id(token),owner(f,v)],{cwd:root,stdout:"pipe",stderr:"inherit"});
      const row=await new Response(result.stdout).json();assert.equal(await result.exited,0);return row;
    }
    const input=[node(),{...node(),auth:[129,0,secret] as HeapNode["auth"]},{...node(),auth:[0,1,secret] as HeapNode["auth"]},{...node(),edges:["target"]} as unknown as HeapNode,node(oversize),node(),node(secret,8),node(emptySecret,0)];
    for(const vp of [0n,2n])await misplaced(await reserveHeap(app.url,flow,vp,[node()]),1n);
    const refused=await reserved(await reserveHeap(app.url,flow,1n,input.slice(1,5)));
    assert.equal(refused.results,null);assert.equal(Object.keys(refused.errors!).length,4);
    assert.equal(refused.timelines.basin.milestone,0n,"a request that reserves nothing creates no Flow");
    assert.deepEqual(await epilogueStatus(app.url,flow),{latest:null,origin:null});
    await createFlows(app.url,flow);
    const response=await reserved(await reserveHeap(app.url,flow,2n,input));
    assert.equal(response.timelines.basin.milestone,2n);
    assert.deepEqual(Object.keys(response.results!),["0","5","6","7"],"a token with another length names another node");
    assert.deepEqual(Object.keys(response.errors!),["1","2","3","4"]);
    assert.deepEqual(Object.values(response.errors!).map(e=>e.code),["height_limit","unsupported_version","invalid_node","token_limit"]);
    const actions=response.results![0].actions,zero=response.results![7].actions;
    assert(actions.write&&actions.preview&&zero.write&&zero.preview);
    const revision = new URL(actions.write.url).pathname.split("/").at(-1)!;
    assert.match(revision,/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    assert(new URL(actions.write.url).pathname.endsWith(`/${objectKeys.userHeap}young/${id(secret)}/${revision}`));
    assert(new URL(actions.read.url).pathname.endsWith(`/${objectKeys.userHeap}old/${id(secret)}/${revision}`));
    assert.equal(new URL(actions.write.url).searchParams.get("X-Amz-SignedHeaders"),"content-length;host;if-none-match");
    assert.deepEqual(actions.write.headers,{"Content-Length":"7","If-None-Match":"*"});
    for(const action of [actions.preview,actions.read]){assert.equal(action.headers["If-Match"],"*");const r=await fetch(action.url,{headers:action.headers});assert([404,412].includes(r.status));await r.arrayBuffer();}
    const first=await get(b,2n),tuples=eventTuples(first);
    assert.deepEqual(tuples.map(tuple=>tuple[2]),["sts/0/databasin/ingestrows","sts/0/databasin/ingestturso"]);
    assert.deepEqual(rangesAt(first),[]);
    const edit=editsAt(first).turso["default.turso"] as WalEdit;
    const initial=editsAt(await get(b,1n)).turso["default.turso"] as WalEdit;
    let image=ingestWal(ingestWal(initial.logical.base!,initial.physical.segments),edit.physical.segments);
    const original=await inspectHeap(image,secret);assert.equal(original.length,7);assert.equal(original.etag,"");assert.equal(original.promoted,"");assert(original.retained);assert(Number.isFinite(Date.parse(original.reserved)));
    const badWrites:[Record<string,string>,Uint8Array][]=[[{"Content-Length":"7"},bytes("payload")],[{...actions.write.headers,"Content-Length":"8"},bytes("payload!")]];
    for(const [headers,body] of badWrites){
      const rejected:Response=await fetch(actions.write.url,{method:"PUT",headers,body:new Blob([new Uint8Array(body)])});assert(rejected.status>=400,"changing length or omitting the write condition invalidates the signature");await rejected.arrayBuffer();
    }
    assert.equal((await committedObjects(s3,b,`${objectKeys.userHeap}young/`)).length,0);
    const put=await fetch(actions.write.url,{method:"PUT",headers:actions.write.headers,body:bytes("payload")});assert(put.ok,await put.text());
    const duplicate=await fetch(actions.write.url,{method:"PUT",headers:actions.write.headers,body:bytes("changed")});assert.equal(duplicate.status,412);await duplicate.arrayBuffer();
    const preview=await fetch(actions.preview.url,{headers:actions.preview.headers});assert.equal(preview.status,200);assert.deepEqual(new Uint8Array(await preview.arrayBuffer()),bytes("payload"));
    const emptyPut=await fetch(zero.write.url,{method:"PUT",headers:zero.write.headers,body:new Uint8Array()});assert(emptyPut.ok,await emptyPut.text());
    const emptyGet=await fetch(zero.preview.url,{headers:zero.preview.headers});assert.equal(emptyGet.status,200);assert.equal((await emptyGet.arrayBuffer()).byteLength,0);
    await s3.send(new PutObjectCommand({Bucket:b,Key:`${objectKeys.userHeap}old/${id(secret)}/${revision}`,Body:bytes("payload")}));
    const old=await fetch(actions.read.url,{headers:actions.read.headers});assert.equal(old.status,200);assert.deepEqual(new Uint8Array(await old.arrayBuffer()),bytes("payload"));
    const retry=await reserved(await reserveHeap(app.url,flow,2n,[node(),node()]));assert.equal(retry.errors,null);assert.deepEqual(Object.keys(retry.results!),["0","1"]);
    assert.equal(retry.timelines.basin.milestone,2n,"a repeat reservation changes nothing and publishes no event");
    await createFlows(app.url,"another-flow");
    const other=await reserved(await reserveHeap(app.url,"another-flow",2n,[node()]));assert.equal(other.errors,null);
    await misplaced(await reserveHeap(app.url,flow,3n,[node()]),2n);
    await status(await commit(app.url,flow,bytes("root marker"),2n),201);
    await misplaced(await reserveHeap(app.url,flow,2n,[node()]),3n);
    await misplaced(await reserveHeap(app.url,flow,4n,[node()]),3n);
    await reserved(await reserveHeap(app.url,flow,3n,[node()]));
    const invalid=await reserved(await reserveHeap(app.url,flow,3n,[{...node(),auth:[0,0,"client-only-malformed-auth-secret"]} as unknown as HeapNode]));
    assert.equal(invalid.results,null);assert.equal(invalid.errors![0].code,"invalid_node");assert.equal(invalid.timelines.basin.milestone,6n);
    const empty=await reserved(await reserveHeap(app.url,flow,3n,[]));assert.equal(empty.errors,null);assert.equal(empty.results,null);assert.equal(empty.timelines.basin.milestone,6n);
    await stop(app.process);
    const copying=await server(b,endpoint,{BASINSYNC_SCRATCH_DIR:stateDir,BASINSYNC_BACKUP_INTERVAL_MS:"10"});
    const cp=await eventually(()=>basinBackup(b),value=>value?.milestone===6n);assert(cp);
    for(let m=3n;m<=6n;m++)image=ingestWal(image,(editsAt(await get(b,m)).turso["default.turso"] as WalEdit).physical.segments);
    assert.deepEqual(cp.blob,image,"reservations and markers share physical recovery and snapshotting");
    assert.deepEqual(await inspectHeap(cp.blob,secret),original,"retries retain original node metadata");
    assert((await inspectHeap(cp.blob,secret,"another-flow")).retained);assert((await inspectHeap(cp.blob,secret,flow,3n)).retained);
    await stop(copying.process);
    const restored=await server(b,endpoint,{BASINSYNC_SCRATCH_DIR:stateDir});
    const beforeRetry=(await fullStatus(restored.url,flow)).timelines.basin.milestone;
    const replayed=await reserved(await reserveHeap(restored.url,flow,3n,[node()]));assert.equal(replayed.errors,null);assert.equal(replayed.timelines.basin.milestone,beforeRetry,"a recovered reservation's repeat publishes nothing");
    await stop(restored.process);
    const secrets=[secret,emptySecret,oversize,bytes("client-only-malformed-auth-secret")];
    function assertNoTokens(contents:Uint8Array){const value=Buffer.from(contents);for(const token of secrets){assert(!value.includes(token),"raw token persisted");assert(!value.includes(Buffer.from(stringify(token).slice(1,-1))),"JSON0 token persisted");}}
    for(const object of await committedObjects(s3,b,"")){assertNoTokens(bytes(object.Key!));const stored=await s3.send(new GetObjectCommand({Bucket:b,Key:object.Key!}));assertNoTokens(await stored.Body!.transformToByteArray());}
    function scan(dir:string){for(const name of readdirSync(dir)){const path=resolve(dir,name);if(statSync(path).isDirectory())scan(path);else assertNoTokens(readFileSync(path));}}
    scan(stateDir);for(const log of [app.log,copying.log,restored.log])assertNoTokens(readFileSync(log));
    const smallBucket=await bucket(),limited=await server(smallBucket,endpoint,{BASINSYNC_HEAP_MAX_HEIGHT:"0",BASINSYNC_HEAP_MAX_TOKEN_BYTES:"4"});
    await createFlows(limited.url,"limits");
    const limits=await reserved(await reserveHeap(limited.url,"limits",2n,[node(bytes("12345")),{...node(bytes("1234")),auth:[1,0,bytes("1234")]},node(bytes("1234"))]));
    assert.equal(limits.errors![0].code,"token_limit");assert.equal(limits.errors![1].code,"height_limit");assert(limits.results![2]);await stop(limited.process);
  });
  await scenario("0zg3 backup recovery", "servers share a scratch folder, and the next to start deletes what a killed one left there", async () => {
    const shared={BASINSYNC_SCRATCH_DIR:`${artifacts}/shared-scratch`};
    const databases=()=>readdirSync(shared.BASINSYNC_SCRATCH_DIR).filter(name=>name.startsWith("database-"));
    const killed=await server(await bucket(),endpoint,shared),before=databases();
    const live=await server(await bucket(),endpoint,shared);
    await status(await commit(live.url,"scratch",bytes("live"),1n),201);
    killed.process.kill("SIGKILL");await killed.process.exited;
    const left=databases().filter(name=>before.includes(name));assert(left.length>0,"a killed server leaves its databases");
    const next=await server(await bucket(),endpoint,shared);
    await eventually(async()=>databases().filter(name=>left.includes(name)),names=>names.length===0);
    await status(await commit(live.url,"scratch",bytes("still live"),2n),201);
    assert.deepEqual(await latestBlob((await fullStatus(live.url,"scratch")).latest!),bytes("still live"));
    await stop(next.process);await stop(live.process);
    assert.deepEqual(databases(),[],"servers that stop delete their own");
  });
  await scenario("0zg3 shallow heap", "a reservation creates its Flow, whose first commit retains what it staged", async () => {
    const b=await bucket(),flow="staged-first",input:HeapNode={auth:[0,0,bytes("staged-before-any-commit")],length:6,edges:[]};
    let app=await server(b);
    const response=await reserveHeap(app.url,flow,1n,[input]);await status(response.clone(),200);
    const result=parse<HeapResponse>(await response.text());assert.equal(result.timelines.basin.milestone,1n);
    const revision=(await materializedRevisions(b))[flow];assert(revision,"the Flow has its revision already");
    assert.deepEqual(await epilogueStatus(app.url,flow),{latest:null,origin:null});
    await mismatch(await commit(app.url,flow,bytes("early"),2n),1n);
    await stop(app.process);
    app=await server(b);
    assert.deepEqual(await epilogueStatus(app.url,flow),{latest:null,origin:null},"a recovered Flow still has no CommitMarker");
    const write=result.results![0].actions.write!;
    const put=await fetch(write.url,{method:"PUT",headers:write.headers,body:bytes("staged")});assert(put.ok,await put.text());
    await status(await commit(app.url,flow,bytes("first"),1n,undefined,[{auth:input.auth,length:input.length,revision:result.results![0].revision}]),201);
    assert.deepEqual(await epilogueStatus(app.url,flow),{latest:{viewpoint:1n},origin:null});
    assert.equal((await materializedRevisions(b))[flow],revision,"committing keeps the Flow's revision");
    await stop(app.process);
  });
  // Reservation and commit batches share the two-slot publication pipeline.
  for(const fault of ["none","before","after"]){
    await scenario("0zg3 shallow heap", `pipelined reservation/commit durability, ambiguous reservation recovery, and competing reservers (fault=${fault})`, async () => {
    const b=await bucket(),gate=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();let puts=0,done=false;
    await seedFlows(b,"pipelined-heap");
    const proxy=relay(async(request,response)=>{
      if(fault==="after"&&request.method==="PUT"&&new URL(request.url).pathname.endsWith(`/${key(2n)}`)){await response.arrayBuffer();return new Response("reply lost",{status:503});}return response;
    },async request=>{
      if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.timeline}`)){puts++;if(puts===1){entered.resolve();await gate.promise;if(fault==="before")return new Response("not stored",{status:503});}}
    });
    const app=await server(b,proxy.url,{BASINSYNC_BATCH_MAX:"1",BASINSYNC_BATCH_WAIT_MS:"0",RUST_LOG:"basinsync=debug"});
    const input:HeapNode={auth:[0,0,bytes("pipeline-client-only-access-token")],length:0,edges:[]};
    const reservation=reserveHeap(app.url,"pipelined-heap",2n,[input]).then(r=>{done=true;return r});await timeout(entered.promise);
    const following=commit(app.url,"pipelined-heap",bytes("root"),2n);await reach(app,"batches",2);
    assert.equal(done,false,"do not release actions before reservation durability");assert.equal(puts,1,"prepared successor must not upload early");
    gate.resolve();const first=await reservation;
    if(fault==="none"){
      await status(first.clone(),200);assert.equal(parse<HeapResponse>(await first.text()).timelines.basin.milestone,2n);
      const second=await following;await status(second.clone(),201);assert.equal(parse<CommitResponse>(await second.text()).timelines.basin.milestone,3n);await stop(app.process);
    }else{
      const error=parse<ApiError>(await first.clone().text());assert.equal(error.timelines.basin.milestone,1n);assert(!("results" in error));await status(first,503);
      await status(await following,503);assert.equal(await timeout(app.process.exited),1);assert.equal(puts,1);
      const restored=await server(b);const retry=await reserveHeap(restored.url,"pipelined-heap",2n,[input]);await status(retry.clone(),200);
      // After a lost reply the stored reservation recovers, so the retry repeats it and publishes nothing.
      assert.equal(parse<HeapResponse>(await retry.text()).timelines.basin.milestone,2n);await stop(restored.process);
    }
    });
  }
  // Concurrent reservers arbitrate with the same conditional Timeline append.
  await scenario("0zg3 shallow heap", "pipelined reservation/commit durability, ambiguous reservation recovery, and competing reservers", async () => {
    const b=await bucket(),gate=Promise.withResolvers<void>();let puts=0;
    const proxy=relay((_,response)=>response,async request=>{
      if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.timeline}`)){if(++puts===2)gate.resolve();await gate.promise;}
    });
    await seedFlows(b,"heap-race-0","heap-race-1");
    const apps=await Promise.all([server(b,proxy.url),server(b,proxy.url)]);
    const nodes:HeapNode[]=[{auth:[0,0,bytes("shared-client-only-reservation-secret")],length:0,edges:[]}];
    const results=await timeout(Promise.all(apps.map((app,i)=>reserveHeap(app.url,`heap-race-${i}`,2n,nodes))));
    assert.deepEqual(results.map(r=>r.status).sort(),[200,503]);
    for(let i=0;i<results.length;i++)await status(results[i],results[i].status);
    await Promise.all(apps.map(app=>stop(app.process)));
    // The winner's repeat changes nothing; only the losing Flow's staging edge needs an event.
    const restored=await server(b);for(let i=0;i<2;i++)await status(await reserveHeap(restored.url,`heap-race-${i}`,2n,nodes),200);
    assert.equal((await committedObjects(s3,b,objectKeys.timeline)).length,4);await stop(restored.process);
  });
  // Independent workers may DELETE the same old revision; neither can erase its replacement.
  await scenario("0zg4 async cleanup", "bounded deferred cleanup, shared retainers, foreground progress during DELETE, revision-safe reuse, late-upload dust, and durable restart recovery", async () => {
    const b=await bucket(),gate=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();let held=false;
    const proxy=relay((_,response)=>response,async request=>{
      if(request.method==="DELETE"&&new URL(request.url).pathname.includes(`/${objectKeys.userHeap}young/`)){held=true;entered.resolve();await gate.promise;}
    });
    const options={BASINSYNC_CLEANUP_INTERVAL_MS:"15",BASINSYNC_SWEEP_BATCH_SIZE:"1",BASINSYNC_SWEEP_EDGE_BATCH_SIZE:"1",BASINSYNC_ERASE_BATCH_SIZE:"1",BASINSYNC_ERASE_CONCURRENCY:"1"};
    const app=await server(b,proxy.url,options),secret=bytes("cleanup-reusable-token"),input:HeapNode={auth:[0,0,secret],length:4,edges:[]};
    await createFlows(app.url,"first","shared","reuse");
    const reserve=async(url:string,flow:string)=>{const r=await reserveHeap(url,flow,2n,[input]);await status(r.clone(),200);return parse<HeapResponse>(await r.text());};
    const initial=await reserve(app.url,"first"),actions=initial.results![0].actions;assert(actions.write&&actions.preview);
    const oldKey=new URL(actions.write.url).pathname.slice(b.length+2);
    const put=await fetch(actions.write.url,{method:"PUT",headers:actions.write.headers,body:bytes("same")});assert(put.ok,await put.text());
    const shared=await reserve(app.url,"shared");assert.equal(new URL(shared.results![0].actions.preview!.url).pathname,new URL(actions.preview.url).pathname);
    const firstCommit=await commit(app.url,"first",bytes("marker"),2n);await status(firstCommit.clone(),201);
    const firstMilestone=parse<CommitResponse>(await firstCommit.text()).timelines.basin.milestone;
    await eventually(()=>fullStatus(app.url,"first"),response=>response.timelines.basin.milestone>firstMilestone);
    assert(!held,"shared retainers keep the node live");
    await status(await commit(app.url,"shared",bytes("marker"),2n),201);
    await timeout(entered.promise);
    const pending=await reserve(app.url,"reuse");assert.equal(pending.errors![0].code,"node_freed");
    await timeout(status(await commit(app.url,"unrelated",bytes("foreground"),1n),201),3000);
    const competing=await server(b,endpoint,options);
    const replacement=await eventually(()=>reserve(competing.url,"reuse"),r=>r.results!==null);
    const next=replacement.results![0].actions;assert(next.write&&next.preview);
    assert.notEqual(new URL(next.write.url).pathname,new URL(actions.write.url).pathname);
    const upload=await fetch(next.write.url,{method:"PUT",headers:next.write.headers,body:bytes("same")});assert(upload.ok,await upload.text());
    gate.resolve();await Bun.sleep(100);
    const live=await fetch(next.preview.url,{headers:next.preview.headers});assert.equal(live.status,200);assert.equal(await live.text(),"same");
    await stop(app.process);await stop(competing.process);
    // An old still-valid PUT can leave dust, without changing the current revision.
    const late=await fetch(actions.write.url,{method:"PUT",headers:actions.write.headers,body:bytes("same")});assert(late.ok,await late.text());
    const objects=await committedObjects(s3,b,`${objectKeys.userHeap}young/`);assert.equal(objects.length,2);assert(objects.some(o=>o.Key===oldKey));
    const restored=await server(b,endpoint,{BASINSYNC_BACKUP_INTERVAL_MS:"10"});
    const again=await reserve(restored.url,"reuse");assert.equal(new URL(again.results![0].actions.preview!.url).pathname,new URL(next.preview.url).pathname);
    const target=again.timelines.basin.milestone;
    const cp=await eventually(()=>basinBackup(b),cp=>!!cp&&cp.milestone>=target);assert(cp);
    let image:Uint8Array|undefined;
    for(let m=1n;m<=cp.milestone;m++){const edit=editsAt(await get(b,m)).turso["default.turso"] as WalEdit;image=ingestWal(image??edit.logical.base!,edit.physical.segments);}
    assert.deepEqual(cp.blob,image,"cleanup and revision reuse survive physical replay and snapshot recovery");
    await stop(restored.process);
  });
  for(const fault of ["before","after"]){
    await scenario("0zg5 deep heap", `deep node DAGs, cached conditional HEADs in both generations, immutable child sets, degree/height limits, nonblocking verification, revision races, bounded recursive reclamation, and snapshot replay (fault=${fault})`, async () => {
    const b=await bucket();let deletes=0,failed=false;const sweeps=new WeakSet<Request>();
    const isSweep=(request:Request)=>request.method==="PUT"&&new URL(request.url).pathname.endsWith(`/${key(4n)}`);
    const proxy=relay(async(request,response)=>{
      if(fault==="after"&&sweeps.has(request)){failed=true;await response.arrayBuffer();return new Response("lost sweep response",{status:503});}return response;
    },async request=>{
      if(request.method==="DELETE")deletes++;
      if(await isSweep(request)){sweeps.add(request);if(fault==="before"){failed=true;return new Response("sweep not stored",{status:503});}}
    });
    const app=await server(b,proxy.url);
    const input:HeapNode={auth:[0,0,bytes(`cleanup-durability-${fault}`)],length:0,edges:[]};
    await createFlows(app.url,"f");
    const reserved=await reserveHeap(app.url,"f",2n,[input]);await status(reserved.clone(),200);
    const actions=parse<HeapResponse>(await reserved.text()).results![0].actions;assert(actions.write);
    const upload=await fetch(actions.write.url,{method:"PUT",headers:actions.write.headers,body:new Uint8Array()});assert(upload.ok);
    await status(await commit(app.url,"f",bytes("marker"),2n),201);
    await stop(app.process);
    const cleaner=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"15"});
    assert.equal(await timeout(cleaner.process.exited),1);assert(failed);assert.equal(deletes,0,"no object erasure before acknowledged durable freeing");
    const retry=await server(b,endpoint,{BASINSYNC_CLEANUP_INTERVAL_MS:"15"});
    await eventually(async()=>{const r=await fetch(actions.preview!.url,{headers:actions.preview!.headers});await r.arrayBuffer();return r.status;},n=>n===404||n===412);
    await stop(retry.process);
    });
  }

  await scenario("0zg5 deep heap", "deep node DAGs, cached conditional HEADs in both generations, immutable child sets, degree/height limits, nonblocking verification, revision races, bounded recursive reclamation, and snapshot replay (1/2)", async () => {
    const b=await bucket(),flows=new Set<string>(),heads=new Map<string,number>();let mode="normal",target="",rootId="",checkedDeletion=false;
    const slow=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();let hold=false;
    async function image(){
      const moments=(await committedKeys(s3,b,objectKeys.timeline)).map(fromKey).sort((a,b)=>a<b?-1:1);
      let bytes:Uint8Array|undefined;
      for(const m of moments){const d=editsAt(await get(b,m)).turso["default.turso"] as WalEdit;bytes=ingestWal(bytes??d.logical.base!,d.physical.segments);}
      assert(bytes);return bytes;
    }
    async function inspect(bytes:Uint8Array,id?:string){
      const path=`${artifacts}/deep-${serial++}.turso`;writeFileSync(path,bytes);
      const args=id?["--heap",path,id,"unused"]:["--graph",path];
      const p=spawn([`${root}/target/debug/examples/frame-fixture`,...args],{cwd:root,stdout:"pipe",stderr:"inherit"});
      const row=await new Response(p.stdout).json();assert.equal(await p.exited,0);return row;
    }
    const proxy=relay((_,response)=>response,async request=>{
      const path=new URL(request.url).pathname;
      if(request.method==="HEAD"&&path.includes(`/${objectKeys.userHeap}`)){
        assert.equal(request.headers.get("if-match"),"*");heads.set(path,(heads.get(path)??0)+1);
        if(path===target&&mode==="denied")return new Response(null,{status:403});
        if(path===target&&mode==="unavailable")return new Response(null,{status:500});
        if(path===target&&hold){entered.resolve();await slow.promise;}
      }
      if(request.method==="DELETE"&&rootId&&path.includes(`/${rootId}/`)){
        const row=await inspect(await image(),rootId);assert.deepEqual(row.children,[]);assert(row.freed);checkedDeletion=true;
      }
    });
    const app=await server(b,proxy.url),nodes=allocations();
    const token=(name:string)=>bytes(`deep-node-auth-private-${name}`);
    const leaf=(name:string):HeapNode=>({auth:[0,0,token(name)],length:1,edges:[]});
    const parent=(height:number,name:string,children:HeapNode[]):HeapNode=>({auth:[height,0,token(name)],length:1,edges:children.map(nodes.to)});
    await createFlows(app.url,"leaves","deep","sharing");
    const reserve=async(flow:string,input:HeapNode[])=>{const r=await reserveHeap(app.url,flow,2n,input);await status(r.clone(),200);const body=parse<HeapResponse>(await r.text());nodes.keep(input,body);if(body.results)flows.add(flow);return body;};
    const upload=async(a:NonNullable<HeapResponse["results"]>[number]["actions"])=>{assert(a.write);const r=await fetch(a.write.url,{method:"PUT",headers:a.write.headers,body:bytes("x")});assert(r.ok,await r.text());};
    const a=leaf("a"),c=leaf("c"),shared=leaf("shared");
    const leaves=await reserve("leaves",[a,shared,c]);for(const result of Object.values(leaves.results!))await upload(result.actions);
    const left=parent(1,"left",[a,shared]),right=parent(1,"right",[shared,c]);
    const leftResult=await reserve("deep",[left]);await upload(leftResult.results![0].actions);
    const rightResult=await reserve("deep",[right]);await upload(rightResult.results![0].actions);
    const sharedPath=new URL(leaves.results![1].actions.preview!.url).pathname;assert.equal(heads.get(sharedPath),1,"ETag cache avoids a second child HEAD");
    const rootNode=parent(2,"root",[left,right]),rootResult=await reserve("deep",[rootNode]);await upload(rootResult.results![0].actions);
    const rootPath=new URL(rootResult.results![0].actions.preview!.url).pathname;rootId=rootPath.split(`/${objectKeys.userHeap}young/`)[1].split("/").slice(0,-1).join("/");
    const repeat=await reserve("sharing",[{...left,edges:[...left.edges].reverse().concat(left.edges[0])}]);assert(repeat.results);assert.equal(new URL(repeat.results![0].actions.preview!.url).pathname,new URL(leftResult.results![0].actions.preview!.url).pathname);
    const longer=await reserve("sharing",[{...left,length:2}]);assert(longer.results![0].actions.write,"another length is another node");
    assert.equal((await reserve("deep",[{...left,edges:[left.edges[0]]}])).errors![0].code,"edges_collision");
    assert.equal((await reserve("deep",[parent(1,"bad-height",[left])])).errors![0].code,"invalid_height");
    assert.equal((await reserve("deep",[parent(1,"unknown",[leaf("unknown-child")])])).errors![0].code,"child_unknown");
    const missing=leaf("missing");const missingResult=await reserve("leaves",[missing]);
    const needsMissing=parent(1,"needs-missing",[missing]);assert.equal((await reserve("deep",[needsMissing])).errors![0].code,"child_missing");
    await upload(missingResult.results![0].actions);assert((await reserve("deep",[needsMissing])).results);
    const oldOnly=leaf("old-only"),oldAllocation=(await reserve("leaves",[oldOnly])).results![0].actions;
    await s3.send(new PutObjectCommand({Bucket:b,Key:new URL(oldAllocation.read.url).pathname.slice(b.length+2),Body:bytes("x")}));
    assert((await reserve("deep",[parent(1,"needs-old",[oldOnly])])).results,"uncached old-generation target is verified");
    const wrong=leaf("wrong-length"),wrongAllocation=(await reserve("leaves",[wrong])).results![0].actions;
    const wrongKey=new URL(wrongAllocation.preview!.url).pathname.slice(b.length+2);
    await s3.send(new PutObjectCommand({Bucket:b,Key:wrongKey,Body:bytes("xx")}));
    assert.equal((await reserve("deep",[parent(1,"bad-content-length",[wrong])])).errors![0].code,"child_length_mismatch");
    // Whatever was promoted counts as present, over a mismatched or absent young object.
    await s3.send(new PutObjectCommand({Bucket:b,Key:new URL(wrongAllocation.read.url).pathname.slice(b.length+2),Body:bytes("yyy")}));
    assert((await reserve("deep",[parent(1,"bad-content-length",[wrong])])).results,"an old object overrides young's wrong length");
    const oldWrong=leaf("old-wrong-length"),oldWrongAllocation=(await reserve("leaves",[oldWrong])).results![0].actions;
    await s3.send(new PutObjectCommand({Bucket:b,Key:new URL(oldWrongAllocation.read.url).pathname.slice(b.length+2),Body:bytes("yyy")}));
    assert((await reserve("deep",[parent(1,"old-bad-content-length",[oldWrong])])).results,"an old object counts whatever its length");
    const guarded=leaf("guarded"),guardedAllocation=(await reserve("leaves",[guarded])).results![0].actions;await upload(guardedAllocation);target=new URL(guardedAllocation.preview!.url).pathname;
    for(const failure of ["denied","unavailable"]){mode=failure;assert.equal((await reserve("deep",[parent(1,"guarded-parent",[guarded])])).errors![0].code,"child_unavailable");}
    mode="normal";hold=true;
    const waiting=reserve("deep",[parent(1,"guarded-parent",[guarded])]);await timeout(entered.promise);
    await timeout(status(await commit(app.url,"unrelated-head",bytes("root"),1n),201),3000);
    slow.resolve();assert((await waiting).results);hold=false;
    const graph=await inspect(await image(),rootId);assert.equal(graph.children.length,2);
    await stop(app.process);
    const limited=await server(await bucket(),endpoint,{BASINSYNC_NODE_MAX_DEGREE:"1"});
    await createFlows(limited.url,"f");
    const degree=await reserveHeap(limited.url,"f",2n,[left]);await status(degree.clone(),200);assert.equal(parse<HeapResponse>(await degree.text()).errors![0].code,"degree_limit");await stop(limited.process);
    const cleaner=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"10",BASINSYNC_SWEEP_EDGE_BATCH_SIZE:"1",BASINSYNC_ERASE_BATCH_SIZE:"1",BASINSYNC_ERASE_CONCURRENCY:"1"});
    for(const flow of flows)await status(await commit(cleaner.url,flow,bytes("marker"),2n),201);
    await eventually(async()=>{const rows=await inspect(await image());return rows;},rows=>rows.userspace_nodes===0&&rows.userspace_edges===0&&rows.sweeping_tasks===0&&rows.marking_tasks===0);
    assert(checkedDeletion,"parent object deletion follows durable outbound edge removal");
    assert.equal((await committedObjects(s3,b,`${objectKeys.userHeap}young/`)).length,0);
    await stop(cleaner.process);
    const restored=await server(b,endpoint,{BASINSYNC_BACKUP_INTERVAL_MS:"10"}),tip=(await fullStatus(restored.url,"deep")).timelines.basin.milestone;
    const cp=await eventually(()=>basinBackup(b),cp=>!!cp&&cp.milestone>=tip);assert(cp);assert.deepEqual(await inspect(cp.blob),{userspace_nodes:0,userspace_edges:0,sweeping_tasks:0,marking_tasks:0});await stop(restored.process);
    for(const object of await committedObjects(s3,b,"")){const r=await s3.send(new GetObjectCommand({Bucket:b,Key:object.Key!}));const body=Buffer.from(await r.Body!.transformToByteArray());assert(!body.includes(bytes("deep-node-auth-private-")),"child access tokens never reach storage");}
  });
  await scenario("0zg5 deep heap", "deep node DAGs, cached conditional HEADs in both generations, immutable child sets, degree/height limits, nonblocking verification, revision races, bounded recursive reclamation, and snapshot replay (2/2)", async () => {
    const b=await bucket(),gate=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();let held=false,target="";
    const proxy=relay(async(request,response)=>{if(!held&&request.method==="HEAD"&&new URL(request.url).pathname===target&&response.status===200){held=true;entered.resolve();await gate.promise;}return response;});
    const app=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"15"});
    const nodes=allocations(),child:HeapNode={auth:[0,0,bytes("verification-race-child")],length:1,edges:[]},parent=():HeapNode=>({auth:[1,0,bytes("verification-race-parent")],length:1,edges:[nodes.to(child)]});
    await createFlows(app.url,"old","parent","replacement");
    const reserve=async(flow:string,input:HeapNode[])=>{const r=await reserveHeap(app.url,flow,2n,input);await status(r.clone(),200);const body=parse<HeapResponse>(await r.text());nodes.keep(input,body);return body;};
    const first=(await reserve("old",[child])).results![0].actions;assert(first.write);const put=await fetch(first.write.url,{method:"PUT",headers:first.write.headers,body:bytes("x")});assert(put.ok);target=new URL(first.preview!.url).pathname;
    const stale=parent(),pending=reserve("parent",[stale]);await timeout(entered.promise);
    await status(await commit(app.url,"old",bytes("marker"),2n),201);
    await eventually(async()=>{const r=await fetch(first.preview!.url,{headers:first.preview!.headers});await r.arrayBuffer();return r.status;},s=>s===404||s===412);
    const replacement=await eventually(()=>reserve("replacement",[child]),r=>!!r.results);const next=replacement.results![0].actions;assert(next.write);assert.notEqual(new URL(next.write.url).pathname,target);
    const write=await fetch(next.write.url,{method:"PUT",headers:next.write.headers,body:bytes("x")});assert(write.ok);gate.resolve();
    const rejected=await pending;assert.equal(rejected.errors![0].code,"child_replaced");assert.equal(rejected.results,null);
    assert.equal((await reserve("parent",[stale])).errors![0].code,"child_replaced");assert((await reserve("parent",[parent()])).results);await stop(app.process);
  });

  await scenario("0zg6 marker edges", "authenticated marker edges, postorder marking, retained DAGs, bounded promotion, conditional COPY, foreground progress, and retry/restart/snapshot recovery (1/3)", async () => {
    const b=await bucket();let holdCopies=false,rootPath="",rootYoung="",copyCount=0,deleteFailed=false,ambiguous=true;
    const gate=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();
    async function image(){
      let bytes:Uint8Array|undefined;
      for(const m of (await committedKeys(s3,b,objectKeys.timeline)).map(fromKey).sort((a,b)=>a<b?-1:1)){
        const d=editsAt(await get(b,m)).turso["default.turso"] as WalEdit;
        bytes=ingestWal(bytes??d.logical.base!,d.physical.segments);
      }
      assert(bytes);return bytes;
    }
    async function inspect(id:string,owner="unused",blob?:Uint8Array){
      const path=`${artifacts}/promotion-${serial++}.turso`;writeFileSync(path,blob??await image());
      const p=spawn([`${root}/target/debug/examples/frame-fixture`,"--heap",path,id,owner],{cwd:root,stdout:"pipe",stderr:"inherit"});
      const row=await new Response(p.stdout).json();assert.equal(await p.exited,0);return row;
    }
    const copies:string[]=[];
    const proxy=relay((request,response)=>{
      if(ambiguous&&request.headers.has("x-amz-copy-source")&&response.ok){ambiguous=false;return new Response("lost COPY reply",{status:500});}
      return response;
    },async request=>{
      const path=new URL(request.url).pathname;
      if(request.method==="PUT"&&path.includes(`/${objectKeys.userHeap}old/`)&&request.headers.has("x-amz-copy-source")){
        assert.equal(request.headers.get("if-none-match"),"*");assert(request.headers.get("x-amz-copy-source-if-match"));
        if(holdCopies&&path===rootPath){entered.resolve();await gate.promise;}
        copies.push(path);if(path===rootPath)copyCount++;
      }
      if(request.method==="DELETE"&&path===rootYoung&&!deleteFailed){deleteFailed=true;return new Response("retry",{status:500});}
    });
    let app=await server(b,proxy.url,{BASINSYNC_NODE_MAX_DEGREE:"1"});
    const auth=(h:number,s:string):HeapNode["auth"]=>[h,0,bytes(`marker-edge-private-${s}`)],nodes=allocations();
    const leaf:HeapNode={auth:auth(0,"leaf"),length:1,edges:[],context:{kind:"leaf",tag:"0x-context"}};
    const orphan:HeapNode={auth:auth(0,"orphan"),length:1,edges:[]};
    await createFlows(app.url,"stage","next");
    const reserve=async(flow:string,input:HeapNode[],vp=2n)=>{const r=await reserveHeap(app.url,flow,vp,input);await status(r.clone(),200);const body=parse<HeapResponse>(await r.text());nodes.keep(input,body);return body;};
    const upload=async(action:NonNullable<HeapResponse["results"]>[number]["actions"]["write"],body=bytes("x"))=>{assert(action);const r=await fetch(action.url,{method:"PUT",headers:action.headers,body});assert(r.ok,await r.text());};
    const leaves=await reserve("stage",[leaf,orphan]);await upload(leaves.results![0].actions.write);await upload(leaves.results![1].actions.write);
    const parent:HeapNode={auth:auth(1,"parent"),length:1,edges:[nodes.to(leaf)],context:{kind:"parent"}};
    const parentActions=(await reserve("stage",[parent])).results![0].actions;assert(parentActions.preview);
    const parentId=new URL(parentActions.preview.url).pathname.split(`/${objectKeys.userHeap}young/`)[1]!.split("/").slice(0,-1).join("/");
    const missing=await commit(app.url,"graph",bytes("marker"),1n,undefined,[nodes.to(parent)]);await status(missing.clone(),422);assert.equal(parse<ApiError>(await missing.text()).error,"child_missing");
    assert.deepEqual(await epilogueStatus(app.url,"graph"),{latest:null,origin:null});
    const unknown=await commit(app.url,"graph",bytes("marker"),1n,undefined,[nodes.to({auth:auth(0,"unknown"),length:1})]);await status(unknown.clone(),422);assert.equal(parse<ApiError>(await unknown.text()).error,"child_unknown");
    await status(await commit(app.url,"graph",bytes("marker"),1n,undefined,[nodes.to(parent),nodes.to(leaf)]),422);
    await status(await commit(app.url,"graph",bytes("marker"),1n,undefined,[nodes.to({auth:[129,0,bytes("too-high")],length:1})]),422);
    await status(await commit(app.url,"graph",bytes("marker"),1n,undefined,[nodes.to({auth:[0,1,bytes("wrong-version")],length:1})]),422);
    await upload(parentActions.write);
    rootPath=new URL(parentActions.read.url).pathname;rootYoung=new URL(parentActions.preview.url).pathname;
    await status(await commit(app.url,"graph",bytes("marker"),1n,undefined,[nodes.to(parent),nodes.to(parent)]),201);
    const markerImage=await image();const owner=`_m_graph/v.${lex(0n)}/e.${lex(1n)}`;
    assert((await inspect(parentId,owner,markerImage)).retained);
    const markerEvent=await get(b,(await committedKeys(s3,b,objectKeys.timeline)).map(fromKey).reduce((a,b)=>a>b?a:b));
    assert.equal((eventTuples(markerEvent)[0]![3] as {markers:Record<string,{edges:string[]}>}).markers.graph!.edges.length,1,"marker edge IDs are deduplicated");
    assert(!Buffer.from(markerEvent).includes(bytes("marker-edge-private-")),"marker auth tokens never persist");
    await mismatch(await commit(app.url,"graph",bytes("wrong"),1n,undefined,[nodes.to(parent)]),2n);
    await status(await commit(app.url,"stage",bytes("release"),2n),201);
    await stop(app.process);
    holdCopies=true;
    app=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"10",BASINSYNC_MARK_BATCH_SIZE:"1",BASINSYNC_SWEEP_EDGE_BATCH_SIZE:"1",BASINSYNC_ERASE_BATCH_SIZE:"1",BASINSYNC_ERASE_CONCURRENCY:"1"});
    await timeout(entered.promise);
    const parentMarked=await inspect(parentId,owner);assert(parentMarked.marked);assert.equal(parentMarked.promoted,"");assert.equal(parentMarked.freed,"");
    assert(!(await committedKeys(s3,b,`${objectKeys.userFlows}graph/`)).some(k=>k.endsWith(`/epilogue/${lex(1n)}`)),"no sign before the entire graph is promoted");
    await timeout(status(await commit(app.url,"foreground",bytes("responsive"),1n),201),3000);
    await s3.send(new CopyObjectCommand({Bucket:b,Key:rootPath.slice(b.length+2),CopySource:rootYoung.slice(1),CopySourceIfMatch:parentMarked.etag,IfNoneMatch:"*"}));
    gate.resolve();holdCopies=false;
    await eventually(()=>inspect(parentId,owner),r=>!!r.promoted);
    await eventually(async()=>exists(b,await signKey(b,"graph",1n)),Boolean);
    assert(deleteFailed&&!ambiguous);assert.equal(copyCount,1,"retry after DELETE failure HEADs the old copy instead of copying again");
    for(const actions of [leaves.results![0].actions,parentActions]){
      const r=await fetch(actions.read.url,{headers:actions.read.headers});assert.equal(r.status,200);assert.deepEqual(new Uint8Array(await r.arrayBuffer()),bytes("x"));
      const expected=actions===parentActions?{kind:"parent"}:{kind:"leaf",tag:"0x-context"};
      for(const [key,value] of Object.entries(expected))assert.equal(r.headers.get(`x-amz-meta-ctx-${key}`),value);
      const y=await fetch(actions.preview!.url,{headers:actions.preview!.headers});assert([404,412].includes(y.status));await y.arrayBuffer();
    }
    await eventually(async()=>{const r=await fetch(leaves.results![1].actions.preview!.url,{headers:leaves.results![1].actions.preview!.headers});await r.arrayBuffer();return r.status;},s=>s===404||s===412);
    const repeated=(await reserve("graph",[parent],2n)).results![0].actions;assert.equal(repeated.write,null);assert.equal(repeated.preview,null);assert.equal(new URL(repeated.read.url).pathname,rootPath);
    // A pointer gives the same URLs, promoted or not, and nothing is said of one that leads nowhere.
    const pointers=[nodes.to(parent),nodes.to(leaf),{...nodes.to(leaf),revision:nodes.to(parent).revision}];
    const resolved=await resolvePointers(app.url,pointers);await status(resolved.clone(),200);
    const {results:found}=parse<Resolutions>(await resolved.text());assert.equal(found.length,3);
    assert.equal(new URL(found[0]!.actions.read.url).pathname,rootPath);assert.equal(new URL(found[0]!.actions.preview.url).pathname,rootYoung);
    const statuses=await Promise.all(found.map(({actions})=>Promise.all([actions.preview,actions.read].map(async action=>{const r=await fetch(action.url,{headers:action.headers});await r.arrayBuffer();return r.ok;}))));
    assert.deepEqual(statuses,[[false,true],[false,true],[false,false]]);
    const newParent:HeapNode={auth:auth(2,"new-parent"),length:1,edges:[nodes.to(parent)]};
    assert((await reserve("next",[newParent])).results);
    await status(await commit(app.url,"other",bytes("old-node-edge"),1n,undefined,[nodes.to(parent)]),201);
    const node=(await inspect(parentId,owner));assert(node.promoted&&node.marked&&!node.freed);
    await stop(app.process);
    app=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"10",BASINSYNC_BACKUP_INTERVAL_MS:"10"});
    const tip=(await fullStatus(app.url,"graph")).timelines.basin.milestone;
    const cp=await eventually(()=>basinBackup(b),v=>!!v&&v.milestone>=tip);assert(cp);
    const restored=await inspect(parentId,owner,cp.blob);assert(restored.retained&&restored.marked&&restored.promoted);
    await stop(app.process);
    assert(copies.length>=2,"both parent and child promoted");
  });
  await scenario("0zg6 marker edges", "authenticated marker edges, postorder marking, retained DAGs, bounded promotion, conditional COPY, foreground progress, and retry/restart/snapshot recovery (2/3)", async () => {
    // Retry an ambiguous successful COPY after restart; old presence protects the young source.
    const b=await bucket();let blocked=true,unsupported=true,ambiguous=true,copyAttempts=0,sourceReads=0;const copyRejected=Promise.withResolvers<void>();
    const proxy=relay(async(request,response)=>{
      if(ambiguous&&!unsupported&&request.headers.has("x-amz-copy-source")&&response.ok){ambiguous=false;await response.arrayBuffer();return new Response("lost COPY reply",{status:500});}
      return response;
    },async request=>{
      const path=new URL(request.url).pathname;
      if(request.method==="PUT"&&path.includes(`/${objectKeys.userHeap}old/`)&&request.headers.has("x-amz-copy-source")){
        copyAttempts++;if(unsupported){copyRejected.resolve();return new Response("unsupported",{status:501});}
      }
      if(request.method==="GET"&&path.includes(`/${objectKeys.userHeap}young/`))sourceReads++;
      if(request.method==="DELETE"&&path.includes(`/${objectKeys.userHeap}young/`)&&blocked)return new Response("deferred",{status:500});
    });
    let app=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"10"});
    const data=new Uint8Array(9*1024*1024+3);data.fill(42);data[0]=7;data[data.length-1]=19;
    const input:HeapNode={auth:[0,0,bytes("promotion-copy-private")],length:data.length,edges:[],context:{kind:"copy",tag:"0#species"}};
    await createFlows(app.url,"f");
    const r=await reserveHeap(app.url,"f",2n,[input]);await status(r.clone(),200);const {actions,revision}=parse<HeapResponse>(await r.text()).results![0],pointer:Pointer={auth:input.auth,length:input.length,revision};assert(actions.write&&actions.preview);
    const p=await fetch(actions.write.url,{method:"PUT",headers:actions.write.headers,body:data});assert(p.ok);
    await status(await commit(app.url,"f",bytes("marker"),2n,undefined,[pointer]),201);
    await timeout(copyRejected.promise);await Bun.sleep(40);assert.equal(sourceReads,0,"COPY failure cannot silently relay bytes");
    await stop(app.process);
    unsupported=false;
    app=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"10"});
    await eventually(async()=>{const r=await fetch(actions.read.url,{headers:actions.read.headers});await r.arrayBuffer();return r.status;},s=>s===200);
    assert.equal(sourceReads,0,"promotion never relays payload bytes");assert(!ambiguous,"HEAD resolves a lost COPY reply");
    const preview=await fetch(actions.preview.url,{headers:actions.preview.headers});assert.equal(preview.status,200);await preview.arrayBuffer();
    await stop(app.process);const before=copyAttempts;blocked=false;
    app=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"10"});
    await eventually(async()=>{const r=await reserveHeap(app.url,"f",3n,[input]);await status(r.clone(),200);return parse<HeapResponse>(await r.text());},r=>r.results?.[0]?.actions.preview===null);
    assert.equal(copyAttempts,before,"restart resumes deletion from verified old object");
    const old=await fetch(actions.read.url,{headers:actions.read.headers});assert.equal(old.status,200);assert.deepEqual(new Uint8Array(await old.arrayBuffer()),data);
    assert.equal(old.headers.get("x-amz-meta-ctx-kind"),"copy");assert.equal(old.headers.get("x-amz-meta-ctx-tag"),"0#species");
    // One URL serves any part, as no Range is signed.
    const {read}=parse<Resolutions>(await (await resolvePointers(app.url,[pointer])).text()).results[0]!.actions;
    for(const [from,to] of [[0,0],[5,4099],[data.length-7,data.length-1]] as const){
      const part=await fetch(read.url,{headers:{...read.headers,Range:`bytes=${from}-${to}`}});
      assert.equal(part.status,206);assert.deepEqual(new Uint8Array(await part.arrayBuffer()),data.slice(from,to+1));
    }
    await stop(app.process);
  });
  await scenario("0zg6 marker edges", "authenticated marker edges, postorder marking, retained DAGs, bounded promotion, conditional COPY, foreground progress, and retry/restart/snapshot recovery (3/3)", async () => {
    // A successful HEAD for a reclaimed revision cannot authorize a marker edge to its replacement.
    const b=await bucket(),gate=Promise.withResolvers<void>(),entered=Promise.withResolvers<void>();let held=false,target="";
    const proxy=relay(async(request,response)=>{if(!held&&request.method==="HEAD"&&new URL(request.url).pathname===target&&response.status===200){held=true;entered.resolve();await gate.promise;}return response;});
    const app=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"15"});
    const node:HeapNode={auth:[0,0,bytes("marker-verification-reuse-private")],length:1,edges:[]};
    await createFlows(app.url,"stage","replacement");
    const reserve=async(flow:string)=>{const r=await reserveHeap(app.url,flow,2n,[node]);await status(r.clone(),200);return parse<HeapResponse>(await r.text());};
    const staged=(await reserve("stage")).results![0],first=staged.actions,to=({revision}:{revision:string}):Pointer=>({auth:node.auth,length:node.length,revision});assert(first.write&&first.preview);
    let r=await fetch(first.write.url,{method:"PUT",headers:first.write.headers,body:bytes("x")});assert(r.ok);target=new URL(first.preview.url).pathname;
    const pending=commit(app.url,"marker",bytes("marker"),1n,undefined,[to(staged)]);await timeout(entered.promise);
    await status(await commit(app.url,"stage",bytes("release"),2n),201);
    await eventually(async()=>{const r=await fetch(first.preview!.url,{headers:first.preview!.headers});await r.arrayBuffer();return r.status;},s=>s===404||s===412);
    const replaced=(await eventually(()=>reserve("replacement"),r=>!!r.results)).results![0],next=replaced.actions;assert(next.write);assert.notEqual(new URL(next.write.url).pathname,target);
    r=await fetch(next.write.url,{method:"PUT",headers:next.write.headers,body:bytes("x")});assert(r.ok);gate.resolve();
    const rejected=await pending;await status(rejected.clone(),422);assert.equal(parse<ApiError>(await rejected.text()).error,"child_replaced");
    const again=await commit(app.url,"marker",bytes("marker"),1n,undefined,[to(staged)]);await status(again.clone(),422);assert.equal(parse<ApiError>(await again.text()).error,"child_replaced");
    assert.deepEqual(await epilogueStatus(app.url,"marker"),{latest:null,origin:null});
    await status(await commit(app.url,"marker",bytes("retry"),1n,undefined,[to(replaced)]),201);
    // A pointer to the first allocation never leads to the second one's object.
    const {results}=parse<Resolutions>(await (await resolvePointers(app.url,[to(staged),to(replaced)])).text());
    const reads=await Promise.all(results.map(async({actions})=>{for(const action of [actions.preview,actions.read]){const r=await fetch(action.url,{headers:action.headers});await r.arrayBuffer();if(r.ok)return true;}return false;}));
    assert.deepEqual(reads,[false,true]);
    await stop(app.process);
  });

  await scenario("0zg6 marker edges", "uncomplemented PromotionSigns, empty graphs, retained tasks until S3 confirmation, ambiguous sign PUTs, restart repair, and mixed-key Epilogue recovery", async () => {
    const b=await bucket(),flow="sign-0x",attempted=Promise.withResolvers<void>();let target="";
    let stored=false,confirm=false,puts=0,rewrites=0;let mismatch=Promise.withResolvers<void>();
    async function counts(image?:Uint8Array){
      if(!image){
      for(const m of (await committedKeys(s3,b,objectKeys.timeline)).map(fromKey).sort((a,b)=>a<b?-1:1)){const d=editsAt(await get(b,m)).turso["default.turso"] as WalEdit;image=ingestWal(image??d.logical.base!,d.physical.segments);}
      }
      assert(image);const path=`${artifacts}/signs-${serial++}.turso`;writeFileSync(path,image);
      const p=spawn([`${root}/target/debug/examples/frame-fixture`,"--graph",path],{cwd:root,stdout:"pipe",stderr:"inherit"});
      const rows=await new Response(p.stdout).json();assert.equal(await p.exited,0);return rows;
    }
    const proxy=relay((request,response)=>{
      if(target&&["GET","HEAD"].includes(request.method)&&new URL(request.url).pathname===`/${b}/${target}`&&response.status===200&&response.headers.get("x-amz-meta-upstream")!=="1")mismatch.resolve();
      if(request.method==="PUT"&&new URL(request.url).pathname===`/${b}/${target}`&&response.ok){rewrites++;stored=true;attempted.resolve();return new Response("lost sign reply",{status:500});}
      return response;
    },async request=>{
      if(!target||new URL(request.url).pathname!==`/${b}/${target}`)return;
      if(request.method==="PUT"){puts++;assert.equal(request.headers.get("if-none-match"),"*");}
      // Confirm a sign by HEAD or GET.
      if(["GET","HEAD"].includes(request.method)){
        assert.equal(request.headers.get("if-match"),"*");assert.equal(request.headers.get("if-none-match"),null);
        if(stored&&!confirm)return new Response(null,{status:500});
      }
    });
    // Positive signs alone cannot be mistaken for a recovery marker.
    await s3.send(new PutObjectCommand({Bucket:b,Key:`${objectKeys.basinEpilogue}${lex(100n)}`,Body:new Uint8Array()}));
    let app=await server(b,proxy.url);
    await status(await commit(app.url,flow,new Uint8Array(),1n),201);
    await status(await commit(app.url,flow,bytes("second"),2n),201);
    target=await signKey(b,flow,1n);
    assert.equal((await counts()).marking_tasks,2,"empty graphs also queue marking tasks");
    await stop(app.process);
    app=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"10"});
    await timeout(attempted.promise);
    assert(await exists(b,target));assert((await counts()).marking_tasks>=1,"unconfirmed sign keeps its task");
    await status(await commit(app.url,"foreground-sign",bytes("responsive"),1n),201);
    await stop(app.process);const before=rewrites;confirm=true;
    for(const metadata of [{},{upstream:"999"}] as Record<string,string>[]){
      mismatch=Promise.withResolvers<void>();
      await s3.send(new PutObjectCommand({Bucket:b,Key:target,Body:wrapEnvelope(new Uint8Array([1]),6),Metadata:metadata}));
      app=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"10"});await timeout(mismatch.promise);
      assert((await counts()).marking_tasks>=1,"sign upstream must match its source Milestone");await stop(app.process);
    }
    await s3.send(new PutObjectCommand({Bucket:b,Key:target,Body:wrapEnvelope(new Uint8Array([1]),6),Metadata:{upstream:"1"}}));
    app=await server(b,proxy.url,{BASINSYNC_CLEANUP_INTERVAL_MS:"10",BASINSYNC_BACKUP_INTERVAL_MS:"10"});
    await eventually(counts,r=>r.marking_tasks===0&&r.sweeping_tasks===0);
    // A conditional create that finds the sign (412) is not a rewrite.
    assert.equal(rewrites,before,"restart confirms an existing sign without rewriting it");
    assert.equal((await s3.send(new HeadObjectCommand({Bucket:b,Key:target}))).Metadata!.upstream,"1");
    assert.equal((await s3.send(new HeadObjectCommand({Bucket:b,Key:await signKey(b,flow,2n)}))).Metadata!.upstream,"2");
    assert(await exists(b,await signKey(b,"foreground-sign",1n)));
    const cp=await eventually(async()=>{const cp=await basinBackup(b);if(!cp)return null;const rows=await counts(cp.blob);return rows.marking_tasks===0&&rows.sweeping_tasks===0?cp:null;},Boolean);assert(cp);
    const cpViewpoint=~unlex(cp.key.slice(objectKeys.basinEpilogue.length));const cpSign=`${objectKeys.basinEpilogue}${lex(cpViewpoint)}`;
    await eventually(()=>exists(b,cpSign),Boolean);
    await eventually(()=>flowBlob(b,flow,2n),v=>!!v);await stop(app.process);
    const objects=await committedObjects(s3,b,await flowPrefix(b,flow));
    assert.deepEqual(objects.map(o=>o.Key),[await flowKey(b,flow,1n),await flowKey(b,flow,2n),await signKey(b,flow,1n),await signKey(b,flow,2n)].sort());
    app=await server(b,proxy.url,{BASINSYNC_BACKUP_INTERVAL_MS:"10"});
    await Bun.sleep(50);assert.equal((await basinBackup(b))!.key,cp.key,"idle restart does not back up its own bookkeeping");
    assert.deepEqual(await epilogueStatus(app.url,flow),{latest:{viewpoint:2n},origin:null});await stop(app.process);
  });

  await scenario("0zg3 shallow heap", "JSON0 context validation, Timeline metadata retention, ambiguous replication, revision-scoped keys, and snapshot-only Flow recovery", async () => {
    const b=await bucket(),flow="context-0-flow",body=bytes("context marker");
    let app=await server(b);
    const context={Kind:"0x-literal",owner:"alice",empty:"", "0-key":"0"};
    for(const invalid of [{"bad name":"x"},{a:"x\r\ny"},{A:"one",a:"two"},{big:"x".repeat(1018)}] as Record<string,string>[]){
      const rejected=await commit(app.url,flow,body,1n,undefined,[],invalid);await status(rejected.clone(),422);
      assert.equal(parse<ApiError>(await rejected.text()).error,"invalid_context");
      assert.equal((await fullStatus(app.url,flow)).latest,null);
    }
    await status(await commit(app.url,flow,body,1n,undefined,[],context),201);
    const initial=(await flowRevisions(b))[flow]!;
    const first=markerAt(await get(b,1n),flow);assert.deepEqual(first.context,context);
    await stop(app.process);
    app=await server(b);
    await status(await commit(app.url,flow,bytes("second"),2n,undefined,[],{owner:"bob"}),201);
    assert.equal(first.covers,"0");
    assert.equal((await flowRevisions(b))[flow],initial,"replay preserves the Flow allocation UUID");
    await stop(app.process);
    let lost=false;
    const proxy=relay(async(request,response)=>{
      if(!lost&&request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.userFlows}`)&&response.ok){lost=true;await response.arrayBuffer();return new Response("lost marker reply",{status:503});}
      return response;
    });
    app=await server(b,proxy.url,{BASINSYNC_BACKUP_INTERVAL_MS:"10"});
    const cp=await eventually(()=>basinBackup(b),cp=>cp?.milestone===2n);assert(cp);assert(lost);
    const firstKey=await flowKey(b,flow,1n),secondKey=await flowKey(b,flow,2n);
    assert(firstKey.includes(`/${initial}/epilogue/`));
    const stored=await s3.send(new GetObjectCommand({Bucket:b,Key:firstKey}));
    assert.deepEqual(envelopeMessage(await stored.Body!.transformToByteArray()),body);
    assert.deepEqual(stored.Metadata,{sha384:sha384(body),covers:"0","ctx-kind":"0x-literal","ctx-owner":"alice","ctx-empty":"","ctx-0-key":"0"});
    const latest=await fullStatus(app.url,flow);assert(new URL(latest.latest!.url!).pathname.endsWith(`/${secondKey}`));
    const second=(await s3.send(new HeadObjectCommand({Bucket:b,Key:secondKey}))).Metadata!;assert.deepEqual([second["ctx-owner"],second.covers],["bob","0"]);
    await stop(app.process);
    // Recover from only the backup; the next commit keeps its existing namespace.
    for(const object of (await committedObjects(s3,b,objectKeys.timeline)))if(fromKey(object.Key!)<=cp.milestone)await s3.send(new DeleteObjectCommand({Bucket:b,Key:object.Key!}));
    app=await server(b,endpoint,{BASINSYNC_BACKUP_INTERVAL_MS:"10"});
    assert.deepEqual(await latestBlob((await fullStatus(app.url,flow)).latest!),bytes("second"));
    const third=await commit(app.url,flow,bytes("third"),3n,undefined,[],{owner:"carol"});await status(third.clone(),201);
    const thirdMilestone=parse<CommitResponse>(await third.text()).timelines.basin.milestone;
    await eventually(()=>basinBackup(b),cp=>!!cp&&cp.milestone>=thirdMilestone);
    const thirdKey=`${objectKeys.userFlows}${flow}/${initial}/epilogue/${lex(~3n)}`;
    assert.equal((await s3.send(new HeadObjectCommand({Bucket:b,Key:thirdKey}))).Metadata!["ctx-owner"],"carol");
    await stop(app.process);
  });

  await scenario("0zg3 shallow heap", "per-node context validation, JSON0 header strings, signed metadata tamper rejection, and immutable reservation context before upload, after replay, and after snapshot recovery", async () => {
    const b=await bucket(),app=await server(b),flow="reservation-context";
    const node:HeapNode={auth:[0,0,bytes("context-node-private-token")],length:1,edges:[],context:{Kind:"0x-literal",owner:"alice",empty:""}};
    const input=[node,{...node,context:{owner:"bob"}},{...node,context:{"bad name":"x"}},{...node,context:{kind:"0x-literal",owner:"alice",empty:""}}];
    await createFlows(app.url,flow,"other-flow");
    const r=await reserveHeap(app.url,flow,2n,input);await status(r.clone(),200);const result=parse<HeapResponse>(await r.text());
    assert.deepEqual(Object.keys(result.results!),["0","3"]);assert.equal(result.errors![1].code,"context_collision");assert.equal(result.errors![2].code,"invalid_context");
    const actions=result.results![0].actions,other=result.results![3].actions;assert(actions.write&&actions.preview&&other.write);
    assert.equal(actions.write.headers["x-amz-meta-ctx-kind"],"0x-literal","JSON0 must not decode header text as a bigint");
    const signed=new URL(actions.write.url).searchParams.get("X-Amz-SignedHeaders")!;
    for(const name of ["kind","owner","empty"])assert(signed.split(";").includes(`x-amz-meta-ctx-${name}`));
    const omitted={...actions.write.headers};delete omitted["x-amz-meta-ctx-owner"];
    for(const headers of [omitted,{...actions.write.headers,"x-amz-meta-ctx-owner":"mallory"}]){
      const bad:Response=await fetch(actions.write.url,{method:"PUT",headers,body:bytes("x")});assert(bad.status>=400);await bad.arrayBuffer();
    }
    for(const context of [{owner:"bob"},{}] as Record<string,string>[]){
      const mismatch=await reserveHeap(app.url,"other-flow",2n,[{...node,context}]);await status(mismatch.clone(),200);
      const rejected=parse<HeapResponse>(await mismatch.text());assert.equal(rejected.results,null);assert.equal(rejected.errors![0].code,"context_collision");
      assert.equal(rejected.timelines.basin.milestone,result.timelines.basin.milestone,"context mismatches do not mutate state");
    }
    const uploaded=await fetch(actions.write.url,{method:"PUT",headers:actions.write.headers,body:bytes("x")});assert(uploaded.ok,await uploaded.text());
    const collision=await fetch(other.write.url,{method:"PUT",headers:other.write.headers,body:bytes("x")});assert.equal(collision.status,412);await collision.arrayBuffer();
    const preview=await fetch(actions.preview.url,{headers:actions.preview.headers});assert.equal(preview.status,200);await preview.arrayBuffer();
    assert.equal(preview.headers.get("x-amz-meta-ctx-kind"),"0x-literal");assert.equal(preview.headers.get("x-amz-meta-ctx-owner"),"alice");
    await stop(app.process);
    const restored=await server(b);
    const again=await reserveHeap(restored.url,flow,2n,[{...node,context:{owner:"carol"}}]);await status(again.clone(),200);
    const rejected=parse<HeapResponse>(await again.text());assert.equal(rejected.results,null);assert.equal(rejected.errors![0].code,"context_collision");
    const retry=await reserveHeap(restored.url,flow,2n,[node]);await status(retry.clone(),200);
    const next=parse<HeapResponse>(await retry.text()).results![0].actions.write!;
    const duplicate=await fetch(next.url,{method:"PUT",headers:next.headers,body:bytes("x")});assert.equal(duplicate.status,412);await duplicate.arrayBuffer();
    const head=await s3.send(new HeadObjectCommand({Bucket:b,Key:new URL(next.url).pathname.slice(b.length+2)}));assert.equal(head.Metadata!["ctx-owner"],"alice");
    const marked=await commit(restored.url,flow,bytes("marker"),2n);await status(marked.clone(),201);await stop(restored.process);
    const markedMilestone=parse<CommitResponse>(await marked.text()).timelines.basin.milestone;
    const copying=await server(b,endpoint,{BASINSYNC_BACKUP_INTERVAL_MS:"10"});
    const cp=await eventually(()=>basinBackup(b),cp=>!!cp&&cp.milestone>=markedMilestone);assert(cp);await stop(copying.process);
    for(const object of (await committedObjects(s3,b,objectKeys.timeline)))if(fromKey(object.Key!)<=cp.milestone)await s3.send(new DeleteObjectCommand({Bucket:b,Key:object.Key!}));
    const snapshotOnly=await server(b);
    const mismatch=await reserveHeap(snapshotOnly.url,flow,3n,[{...node,context:{owner:"bob"}}]);await status(mismatch.clone(),200);
    const fromSnapshot=parse<HeapResponse>(await mismatch.text());assert.equal(fromSnapshot.results,null);assert.equal(fromSnapshot.errors![0].code,"context_collision");
    const matching=await reserveHeap(snapshotOnly.url,flow,3n,[node]);await status(matching.clone(),200);assert.equal(parse<HeapResponse>(await matching.text()).errors,null);
    await stop(snapshotOnly.process);
  });

  await scenario("0zg3 shallow heap", "competing Heap contexts have one durable agreement and reject the losing context after recovery", async () => {
    const b=await bucket(),entered=Promise.withResolvers<void>(),release=Promise.withResolvers<void>();let puts=0;
    const proxy=relay((_,response)=>response,async request=>{
      if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.timeline}`)){
        if(++puts===2)entered.resolve();await release.promise;
      }
    });
    await seedFlows(b,"race-0","race-1");
    const servers=await Promise.all([server(b,proxy.url),server(b,proxy.url)]);
    const inputs:HeapNode[]=["alice","bob"].map(owner=>({auth:[0,0,bytes("racing-context-token")],length:1,edges:[],context:{owner}}));
    const pending=Promise.all(servers.map((app,index)=>reserveHeap(app.url,`race-${index}`,2n,[inputs[index]!])));
    await timeout(entered.promise);release.resolve();const replies=await pending;
    assert.deepEqual(replies.map(r=>r.status).sort(),[200,503]);
    const winner=replies.findIndex(r=>r.status===200),loser=1-winner;
    await status(replies[winner]!.clone(),200);assert.equal(parse<HeapResponse>(await replies[winner]!.text()).errors,null);
    await status(replies[loser]!,503);await Promise.all(servers.map(app=>stop(app.process)));
    const restored=await server(b);
    const retry=await reserveHeap(restored.url,`race-${loser}`,2n,[inputs[loser]!]);await status(retry.clone(),200);
    const rejected=parse<HeapResponse>(await retry.text());assert.equal(rejected.results,null);assert.equal(rejected.errors![0].code,"context_collision");
    assert.equal(rejected.timelines.basin.milestone,3n);
    const matching=await reserveHeap(restored.url,`race-${loser}`,2n,[inputs[winner]!]);await status(matching.clone(),200);
    assert.equal(parse<HeapResponse>(await matching.text()).errors,null);await stop(restored.process);
  });

  const ok=report();
  console.log(`Integration ${ok?"passed":"failed"}. Logs: ${artifacts}`);
  if(!ok)process.exitCode=1;
} finally {
  // The first is the S3 gateway.
  await Promise.all(processes.slice(1).map(stop));
  await checkRows(s3,wrote);
  await stop(processes[0]!);
  await Promise.all(relays.map(r=>r.stop(true)));
  s3.destroy();
}
