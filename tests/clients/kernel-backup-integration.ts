import assert from "node:assert/strict";
import {GetObjectCommand, ListObjectsV2Command, DeleteObjectCommand, PutObjectCommand} from "@aws-sdk/client-s3";
import {within,fixture,eventually} from "./analogue-fixture";
import {commit,epilogueStatus,sha384} from "./client";
import {toObject} from "./flexbuffer";
import {message} from "./envbuf";
import {fromKey,key} from "./timeline";
import {deltasAt,eventTuples,entriesAt,manifestRange,trimMargins,type WalDelta} from "./events";
import {append,hex} from "./crc32c";
import {ingestWal} from "./wal";
import { objectKeys } from "./object-keys";
import { passed } from "./scenarios";

type Node={id:string;revision:string;length:number;sha384:string};
type Graph={version:string;milestone:string;coordinate:string;crc32c:string;parent:string;databases:Record<string,Node>};
const f=await fixture("kernel-backup");
async function object(bucket:string,key:string){const r=await f.s3.send(new GetObjectCommand({Bucket:bucket,Key:key}));return {body:await r.Body!.transformToByteArray(),metadata:r.Metadata!};}
async function latest(bucket:string){const l=await f.s3.send(new ListObjectsV2Command({Bucket:bucket,Prefix:objectKeys.basinEpilogue}));const key=l.Contents?.find(o=>o.Size!>=16&&o.Key!.startsWith(`${objectKeys.basinEpilogue}0y`))?.Key;if(!key)return null;const r=await object(bucket,key);return {...r,key,graph:toObject(message(r.body)) as Graph};}
function nodeKey(n:Node,generation="young"){return `${objectKeys.kernelHeap}${generation}/${n.id}/${n.revision}`;}
async function nodeObject(bucket:string,n:Node){for(const generation of ["old","young"]){const key=nodeKey(n,generation);try{return {...await object(bucket,key),key};}catch(error){if((error as {$metadata?:{httpStatusCode?:number}}).$metadata?.httpStatusCode!==404)throw error;}}throw Error("missing database node");}
try {
  // Export and PUTs run outside preparation; foreground writes pass a paused backup.
  const bucket=await f.bucket(),entered=Promise.withResolvers<void>(),release=Promise.withResolvers<void>();let held=false;
  const proxy=f.relay(async(request,next)=>{
    if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.kernelHeap}young/`)&&!held){held=true;entered.resolve();await release.promise;}
    return next();
  });
  const app=await f.server(bucket,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},proxy);
  assert.equal((await commit(app.url,"kernel",new Uint8Array([1,2]),0n)).status,201);
  await within(entered.promise,"entered");
  assert.equal((await commit(app.url,"kernel",new Uint8Array([3,4]),1n)).status,201);
  release.resolve();
  const cp=await eventually(()=>latest(bucket),cp=>!!cp&&BigInt(cp.graph.milestone)>=3n);assert(cp);
  await eventually(async()=>JSON.stringify((await latest(bucket))!.graph),v=>v===JSON.stringify(cp.graph));
  await f.stop(app.process);
  const root=(await latest(bucket))!;
  assert.deepEqual(Object.keys(root.graph.databases).sort(),["default.turso","kernel.turso"]);
  assert.equal(root.metadata.sha384,sha384(message(root.body)));
  // All published groups contain both databases, including reserve-only/commitkernel groups.
  const listed=await f.s3.send(new ListObjectsV2Command({Bucket:bucket,Prefix:objectKeys.timeline}));
  const keys=listed.Contents!.map(o=>o.Key!).sort((a,b)=>Number(fromKey(a)-fromKey(b)));
  const images:Record<string,Uint8Array>={};let reserved=false,committed=false;const atSnapshot:Record<string,Uint8Array>={};
  for(const key of keys){const r=await object(bucket,key),deltas=deltasAt(r.body).turso;assert.deepEqual(Object.keys(deltas).sort(),["default.turso","kernel.turso"]);
    for(const [id,raw] of Object.entries(deltas)){const d=raw as WalDelta;images[id]=ingestWal(images[id]??d.logical.base!,d.physical.segments);}
    if(fromKey(key)===BigInt(root.graph.milestone))for(const [id,bytes] of Object.entries(images))atSnapshot[id]=bytes.slice();
    if(entriesAt(r.body).length===0&&eventTuples(r.body).every(t=>t[2]!=="sts/0/databasin/commitkernel"))reserved=true;
    if(eventTuples(r.body).some(t=>t[2]==="sts/0/databasin/commitkernel"))committed=true;
  }
  assert(reserved&&committed);
  for(const [id,node] of Object.entries(root.graph.databases)){const r=await nodeObject(bucket,node);assert.equal(r.body.length,node.length);assert.equal(sha384(r.body),node.sha384);assert.deepEqual(r.body,atSnapshot[id]);}
  const before=await f.recover(bucket,"sequential");
  const damaged=root.graph.databases["kernel.turso"],stored=await nodeObject(bucket,damaged),bad=stored.body.slice();bad[100]^=1;
  await f.s3.send(new PutObjectCommand({Bucket:bucket,Key:stored.key,Body:bad,Metadata:stored.metadata}));
  // A corrupt image discards its whole pair: recovery uses an older anchor or the Timeline.
  for(const corrupt of [bad,bad.slice(1)]){
    await f.s3.send(new PutObjectCommand({Bucket:bucket,Key:stored.key,Body:corrupt,Metadata:stored.metadata}));
    const replayed=await f.recover(bucket,"sequential");assert.deepEqual([replayed.sha384,replayed.kernel_sha384,replayed.milestone,replayed.crc32c],[before.sha384,before.kernel_sha384,before.milestone,before.crc32c]);
  }
  await f.s3.send(new DeleteObjectCommand({Bucket:bucket,Key:stored.key}));
  await assert.rejects(()=>f.recover(bucket,"sequential"),"missing companion image must fail the whole recovery");
  await f.s3.send(new PutObjectCommand({Bucket:bucket,Key:stored.key,Body:stored.body,Metadata:stored.metadata}));
  // Evict only the covered prefix, preserving the backup's own reservation/commit suffix.
  for(const key of keys)if(fromKey(key)<=BigInt(root.graph.milestone))await f.s3.send(new DeleteObjectCommand({Bucket:bucket,Key:key}));
  const after=await f.recover(bucket,"bulk-parallel");assert.equal(after.sha384,before.sha384);assert.equal(after.kernel_sha384,before.kernel_sha384);assert(before.kernel_sha384);assert.equal(after.crc32c,before.crc32c);assert.equal(after.coordinate,before.coordinate);
  const recovered=await f.server(bucket);assert.equal((await epilogueStatus(recovered.url,"kernel")).latest!.viewpoint,1n);assert.equal((await commit(recovered.url,"kernel",new Uint8Array([5]),2n)).status,201);await f.stop(recovered.process);
  // A durable commitkernel survives loss of its root PUT reply and restart.
  const interrupted=await f.bucket();let reject=true;const attempted=Promise.withResolvers<void>();
  const broken=f.relay(async(request,next)=>{
    if(reject&&request.method==="PUT"&&new URL(request.url).pathname.startsWith(`/${interrupted}/${objectKeys.basinEpilogue}`)){attempted.resolve();return new Response("root unavailable",{status:500});}
    return next();
  });
  const first=await f.server(interrupted,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},broken);
  assert.equal((await commit(first.url,"interrupted",new Uint8Array([7]),0n)).status,201);await within(attempted.promise,"attempted");await f.stop(first.process);
  assert.equal(await latest(interrupted),null);
  const pending=await f.recover(interrupted,"sequential");assert(BigInt(pending.milestone)>=3n);
  reject=false;const restarted=await f.server(interrupted,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},broken);
  const repaired=await eventually(()=>latest(interrupted),Boolean);assert(repaired);
  // Shutdown drains uploads started in this window, so the count is settled.
  await Bun.sleep(150);await f.stop(restarted.process);
  assert.equal((await f.s3.send(new ListObjectsV2Command({Bucket:interrupted,Prefix:objectKeys.kernelHeap}))).Contents!.length,2,"bookkeeping must not recursively create backups");
  // Shutdown keeps the internal handler alive while a pinned image PUT is blocked.
  const draining=await f.bucket(),uploadEntered=Promise.withResolvers<void>(),uploadRelease=Promise.withResolvers<void>();let paused=false;
  const blocked=f.relay(async(request,next)=>{if(!paused&&request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.kernelHeap}young/`)){paused=true;uploadEntered.resolve();await uploadRelease.promise;}return next();});
  const closing=await f.server(draining,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},blocked);
  assert.equal((await commit(closing.url,"drain",new Uint8Array([8]),0n)).status,201);await within(uploadEntered.promise,"uploadEntered");
  const stopped=f.stop(closing.process);await Bun.sleep(50);assert.equal(closing.process.exitCode,null);uploadRelease.resolve();await stopped;
  assert(await latest(draining));assert.equal((await f.recover(draining,"sequential")).flows.drain,"0");
  // Independent processes may lose the Timeline race; their published roots stay gapless.
  const racing=await f.bucket(),seed=await f.server(racing);
  assert.equal((await commit(seed.url,"race",new Uint8Array([8]),0n)).status,201);await f.stop(seed.process);
  const competitors=await Promise.all([f.server(racing,{BASINSYNC_BACKUP_INTERVAL_MS:"200"}),f.server(racing,{BASINSYNC_BACKUP_INTERVAL_MS:"200"})]);
  await eventually(()=>latest(racing),Boolean);await Bun.sleep(250);
  const roots=await f.s3.send(new ListObjectsV2Command({Bucket:racing,Prefix:objectKeys.basinEpilogue}));assert.equal(roots.Contents!.filter(o=>o.Key!.startsWith(`${objectKeys.basinEpilogue}0y`)).length,1);
  for(const app of competitors){if(app.process.exitCode===null)await f.stop(app.process);else assert.equal(app.process.exitCode,1);}
  assert.equal((await f.recover(racing,"sequential")).flows.race,"0");
  // Ambiguous root replies are resolved by reading the immutable root back.
  const ambiguous=await f.bucket();let lost=0;
  const lose=f.relay(async(request,next)=>{const response=await next();if(request.method==="PUT"&&new URL(request.url).pathname.startsWith(`/${ambiguous}/${objectKeys.basinEpilogue}0y`)&&response.ok){lost++;await response.arrayBuffer();return new Response("lost reply",{status:503});}return response;});
  const uncertain=await f.server(ambiguous,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},lose);
  assert.equal((await commit(uncertain.url,"uncertain",new Uint8Array([9]),0n)).status,201);await eventually(()=>latest(ambiguous),Boolean);await f.stop(uncertain.process);assert.equal(lost,1);
  assert.equal((await f.recover(ambiguous,"sequential")).flows.uncertain,"0");
  // Restore uses whichever generation holds the image its root names.
  const kept=await latest(ambiguous);assert(kept);
  for(const node of Object.values(kept.graph.databases as Record<string,Node>)){
    const image=await nodeObject(ambiguous,node);assert.equal(sha384(image.body),node.sha384);
    await f.s3.send(new PutObjectCommand({Bucket:ambiguous,Key:nodeKey(node),Body:image.body,Metadata:image.metadata}));
    await f.s3.send(new PutObjectCommand({Bucket:ambiguous,Key:nodeKey(node,"old"),Body:new Uint8Array([1])}));
  }
  assert.equal((await f.recover(ambiguous,"sequential")).flows.uncertain,"0");
  // A corrupt newest pair falls back to the older anchor once the Timeline alone cannot replace it.
  const layered=await f.bucket(),layers=await f.server(layered,{BASINSYNC_BACKUP_INTERVAL_MS:"30"});
  assert.equal((await commit(layers.url,"layered",new Uint8Array([1]),0n)).status,201);
  const older=await eventually(()=>latest(layered),Boolean);assert(older);
  assert.equal((await commit(layers.url,"layered",new Uint8Array([2]),1n)).status,201);const advanced=(await epilogueStatus(layers.url,"layered")).timelines.basin.milestone;
  const newer=await eventually(()=>latest(layered),cp=>!!cp&&BigInt(cp.graph.milestone)>=advanced);assert(newer);await f.stop(layers.process);
  const intact=await f.recover(layered,"sequential");assert.equal(intact.flows.layered,"1");
  const events=(await f.s3.send(new ListObjectsV2Command({Bucket:layered,Prefix:objectKeys.timeline}))).Contents!.map(o=>o.Key!);
  for(const key of events)if(fromKey(key)<=BigInt(older.graph.milestone))await f.s3.send(new DeleteObjectCommand({Bucket:layered,Key:key}));
  // Wrong bytes of the right length.
  const corrupt=async(node:Node)=>{const {body,key,metadata}=await nodeObject(layered,node);const bytes=body.slice();bytes[100]^=1;await f.s3.send(new PutObjectCommand({Bucket:layered,Key:key,Body:bytes,Metadata:metadata}));};
  const newest=newer.graph.databases["default.turso"] as Node;
  // A read that fails proves nothing about the image, so recovery stops instead of falling back.
  const unreadable=f.relay(async(request,next)=>request.method==="GET"&&decodeURIComponent(new URL(request.url).pathname).includes(newest.id)?new Response("unavailable",{status:500}):next());
  await assert.rejects(()=>f.recover(layered,"sequential",unreadable),"a failed read is not a mismatch");
  await corrupt(newest);const fallback=await f.recover(layered,"sequential");
  assert.deepEqual([fallback.sha384,fallback.kernel_sha384,fallback.milestone,fallback.crc32c],[intact.sha384,intact.kernel_sha384,intact.milestone,intact.crc32c]);
  const healed=await f.server(layered,{BASINSYNC_BACKUP_INTERVAL_MS:"30"});assert.equal((await commit(healed.url,"layered",new Uint8Array([3]),2n)).status,201);
  await eventually(()=>latest(layered),cp=>!!cp&&BigInt(cp.graph.milestone)>BigInt(newer.graph.milestone));await f.stop(healed.process);
  const stale=(await f.s3.send(new ListObjectsV2Command({Bucket:layered,Prefix:objectKeys.kernelHeap}))).Contents!;
  for(const image of stale)await f.s3.send(new PutObjectCommand({Bucket:layered,Key:image.Key!,Body:new Uint8Array(image.Size!)}));
  await assert.rejects(()=>f.recover(layered,"sequential"),"no usable anchor and no complete Timeline");
  // Image upload failure cannot acknowledge a root; retry leaves foreground writes available.
  const failed=await f.bucket();let fail=true;const failure=Promise.withResolvers<void>();
  const badUpload=f.relay(async(request,next)=>{if(fail&&request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.kernelHeap}young/`)){fail=false;failure.resolve();return new Response("image unavailable",{status:500});}return next();});
  const retry=await f.server(failed,{BASINSYNC_BACKUP_INTERVAL_MS:"60"},badUpload);
  assert.equal((await commit(retry.url,"retry",new Uint8Array([1]),0n)).status,201);await within(failure.promise,"failure");
  assert.equal((await commit(retry.url,"retry",new Uint8Array([2]),1n)).status,201);const tip=(await epilogueStatus(retry.url,"retry")).timelines.basin.milestone;
  await eventually(()=>latest(failed),cp=>!!cp&&BigInt(cp.graph.milestone)>=tip);await f.stop(retry.process);
  // Whatever was promoted counts as present, over an absent or mismatched young object.
  const promoted=await f.bucket(),swapped=new Set<string>();
  const swap=f.relay(async(request,next)=>{
    const response=await next(),key=decodeURIComponent(new URL(request.url).pathname.slice(promoted.length+2));
    if(request.method!=="PUT"||!key.startsWith(`${objectKeys.kernelHeap}young/`)||!response.ok||swapped.size===2)return response;
    await f.s3.send(new PutObjectCommand({Bucket:promoted,Key:key.replace("/young/","/old/"),Body:new Uint8Array([1])}));
    if(swapped.size===0)await f.s3.send(new DeleteObjectCommand({Bucket:promoted,Key:key}));else await f.s3.send(new PutObjectCommand({Bucket:promoted,Key:key,Body:new Uint8Array([1,2])}));
    swapped.add(key);return response;
  });
  const present=await f.server(promoted,{BASINSYNC_BACKUP_INTERVAL_MS:"30",BASINSYNC_CLEANUP_INTERVAL_MS:"0"},swap);
  assert.equal((await commit(present.url,"promoted",new Uint8Array([1]),0n)).status,201);
  const presentRoot=await eventually(()=>latest(promoted),Boolean);assert(presentRoot);await f.stop(present.process);
  assert.deepEqual(Object.values(presentRoot.graph.databases).map(n=>nodeKey(n)).sort(),[...swapped].sort(),"the first backup's root commits");
  // A first event whose initial image is padded supplies a large database, not a second server backup mode.
  const large=await f.bucket(),fixture=Bun.spawn([`${f.root}/target/debug/examples/frame-fixture`,"--padded"],{stdin:"pipe",stdout:"pipe",stderr:"inherit"});
  fixture.stdin.write(JSON.stringify({large:{viewpoint:"0",blob:[1],sha384:sha384(new Uint8Array([1])),context:{},edges:[]}}));fixture.stdin.end();
  const payload=new Uint8Array(await new Response(fixture.stdout).arrayBuffer());assert.equal(await fixture.exited,0);const range=manifestRange(payload)!;await f.s3.send(new PutObjectCommand({Bucket:large,Key:key(1n),Body:payload,IfNoneMatch:"*",Metadata:{coordinate:"0","base-crc32c":hex(0),crc32c:hex(append(0,trimMargins(payload))),"manifest-range":`bytes=${range.start}-${range.end-1}`}}));
  let largePuts=0,posts=0;
  const observing=f.relay(async(request,next)=>{const path=new URL(request.url).pathname;if(path.includes(`/${objectKeys.kernelHeap}young/`)){if(request.method==="POST")posts++;if(request.method==="PUT"&&Number(request.headers.get("content-length"))>8*1024*1024){largePuts++;assert.equal(request.headers.get("if-none-match"),"*");}}return next();});
  const big=await f.server(large,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},observing);
  const largeRoot=await eventually(()=>latest(large),Boolean);assert(largeRoot);assert(largeRoot.graph.databases["default.turso"].length>8*1024*1024);assert.equal(largePuts,1);assert.equal(posts,0);await f.stop(big.process);
  assert.equal((await f.recover(large,"sequential")).flows.large,"0");
  // A backup waits until catching up from the latest published one costs enough GETs or bytes.
  {
    const bucket=await f.bucket();
    const app=await f.server(bucket,{BASINSYNC_BACKUP_INTERVAL_MS:"30",BASINSYNC_BACKUP_MIN_GETS:"3",BASINSYNC_BACKUP_MIN_BYTES:String(2**40)});
    for(const v of [0n,1n])assert.equal((await commit(app.url,"gets",new Uint8Array([Number(v)]),v)).status,201);
    await Bun.sleep(300);
    assert.equal(await latest(bucket),null,"two events need fewer GETs than the threshold");
    assert.equal((await commit(app.url,"gets",new Uint8Array([2]),2n)).status,201);
    await eventually(()=>latest(bucket),cp=>!!cp&&BigInt(cp.graph.milestone)>=3n);
    await f.stop(app.process);
  }
  {
    const bucket=await f.bucket();
    const app=await f.server(bucket,{BASINSYNC_BACKUP_INTERVAL_MS:"30",BASINSYNC_BACKUP_MIN_GETS:"1000",BASINSYNC_BACKUP_MIN_BYTES:String(2**20)});
    assert.equal((await commit(app.url,"bytes",new Uint8Array([1]),0n)).status,201);
    await Bun.sleep(300);
    assert.equal(await latest(bucket),null,"a small event is fewer bytes than the threshold");
    const large=new Uint8Array(3*2**19);for(let i=0;i<large.length;i++)large[i]=(i*2654435761)>>>24;
    assert.equal((await commit(app.url,"bytes",large,1n)).status,201);
    await eventually(()=>latest(bucket),cp=>!!cp&&BigInt(cp.graph.milestone)>=2n);
    await f.stop(app.process);
  }
  passed("0zg7 backup nodes", `paired KernelSpace backup nodes, published internal reservations, commitkernel, foreground progress, prefix-only eviction, interrupted root repair, and catch-up cost thresholds; ${f.artifacts}`);
}finally{await f.close();}
