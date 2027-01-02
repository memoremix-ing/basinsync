import assert from "node:assert/strict";
import {GetObjectCommand, DeleteObjectCommand, PutObjectCommand} from "@aws-sdk/client-s3";
import {within,fixture,eventually} from "./analogue-fixture";
import {commit,epilogueStatus,sha384} from "./client";
import {toObject} from "./flexbuffer";
import {message} from "./envbuf";
import {fromKey,key} from "./timeline";
import {eventTuples,entriesAt,manifestRange,trimMargins,withRows} from "./events";
import {append,hex} from "./crc32c";
import {Basin,replay,rowsAt,sameRows,type Named} from "./rows";
import {newest,nodeKey,nodeObject as nodeIn,nodesOf,tablesOf,type Graph,type Node} from "./backups";
import { objectKeys } from "./object-keys";
import { report, scenario } from "./scenarios";
import { committedObjects } from "./listing";

const f=await fixture("kernel-backup");
const nodeObject=(bucket:string,node:Node)=>nodeIn(f.s3,bucket,node);
async function object(bucket:string,key:string){const r=await f.s3.send(new GetObjectCommand({Bucket:bucket,Key:key}));return {body:await r.Body!.transformToByteArray(),metadata:r.Metadata!};}
async function latest(bucket:string){const l=await committedObjects(f.s3,bucket,objectKeys.basinEpilogue);const key=l.find(o=>o.Size!>=16&&o.Key!.startsWith(`${objectKeys.basinEpilogue}0y`))?.Key;if(!key)return null;const r=await object(bucket,key);return {...r,key,graph:toObject(message(r.body)) as Graph};}
const rowsOf=(bucket:string,root:{body:Uint8Array;key:string})=>tablesOf(f.s3,bucket,message(root.body),`${f.artifacts}/rows-${crypto.randomUUID()}`);
const flipped=(bytes:Uint8Array)=>{const bad=bytes.slice();bad[bad.length>>1]!^=1;return bad;};
try {
  await scenario("0zg7","a backup shares the files of the one before, and adds only what changed since",async()=>{
    const bucket=await f.bucket();let viewpoint=0n,root:Awaited<ReturnType<typeof latest>>=null;
    const advance=async(url:string)=>{
      const milestone=await f.committed(url,"changes",new Uint8Array([Number(viewpoint)]),++viewpoint);
      root=await eventually(()=>latest(bucket),root=>!!root&&BigInt(root.graph.milestone)>=milestone);assert(root);
      const {milestone:at,tables}=await rowsOf(bucket,root);assert.equal(at,root.graph.milestone);
      sameRows(tables,await replay(f.s3,bucket,BigInt(at)));
      return root.graph;
    };
    const app=await f.server(bucket,{BASINSYNC_BACKUP_INTERVAL_MS:"30",BASINSYNC_BACKUP_CHANGES_PERCENT:"1000"});
    const {image}=await advance(app.url);
    for(let n=0;n<12;n++){
      const graph=await advance(app.url);assert.deepEqual(graph.image,image);assert(graph.changes.length>0);
      assert(graph.changes.length<12,"small files are merged");
      assert(newest(graph).length<image.node.length);
    }
    await f.stop(app.process);
    // A server that began from a backup adds to that one's files too.
    const again=await f.server(bucket,{BASINSYNC_BACKUP_INTERVAL_MS:"30",BASINSYNC_BACKUP_CHANGES_PERCENT:"1000"});
    assert.deepEqual((await advance(again.url)).image,image);await f.stop(again.process);
    const recovered=await f.recover(bucket,"sequential");
    for(const {Key} of await committedObjects(f.s3,bucket,objectKeys.timeline))if(fromKey(Key!)<=BigInt(root!.graph.milestone))await f.s3.send(new DeleteObjectCommand({Bucket:bucket,Key}));
    assert.deepEqual((await f.recover(bucket,"sequential")).state,recovered.state);
    // With little room for changes, each backup is a whole image.
    const whole=await f.server(bucket,{BASINSYNC_BACKUP_INTERVAL_MS:"30",BASINSYNC_BACKUP_CHANGES_PERCENT:"1"});
    await f.committed(whole.url,"changes",new Uint8Array([1]),++viewpoint);
    const last=await eventually(()=>latest(bucket),last=>last!.key!==root!.key);await f.stop(whole.process);
    assert.deepEqual(last!.graph.changes,[]);assert.notDeepEqual(last!.graph.image,image);
  });
  await scenario("0zg7","a server with any engine goes on from a backup of any other, and then makes its own",async()=>{
    const bucket=await f.bucket();let viewpoint=0n;
    for(const name of ["turso","redb","sqlite","turso","sqlite","redb","turso"]){
      const app=await f.server(bucket,{BASINSYNC_ENGINE:name,BASINSYNC_BACKUP_INTERVAL_MS:"30"});
      if(viewpoint)assert.equal((await epilogueStatus(app.url,"engines")).latest!.viewpoint,viewpoint);
      const milestone=await f.committed(app.url,"engines",new Uint8Array([Number(viewpoint)]),++viewpoint);
      const root=await eventually(()=>latest(bucket),root=>!!root&&BigInt(root.graph.milestone)>=milestone);assert(root);await f.stop(app.process);
      assert.equal(root.graph.image.engine.split("/")[0],name);
      // The next has to use this backup.
      for(const {Key} of await committedObjects(f.s3,bucket,objectKeys.timeline))if(fromKey(Key!)<=BigInt(root.graph.milestone))await f.s3.send(new DeleteObjectCommand({Bucket:bucket,Key}));
    }
    const [one,...others]=await Promise.all(["turso","redb","sqlite"].map(name=>f.recover(bucket,"sequential",undefined,false,{BASINSYNC_ENGINE:name})));
    for(const other of others)assert.deepEqual([other.state,other.milestone,other.crc32c,other.flows],[one.state,one.milestone,one.crc32c,one.flows]);
    assert.equal(one.flows.engines,String(viewpoint));
  });
  await scenario("0zg2","a server that can't write its rows any more stops, and the next goes on with all that it took",async()=>{
    // redb takes no more writes once one has failed, and no file of this server can pass 1,200 KB.
    const bucket=await f.bucket(),limited=["bash","-c",`trap '' XFSZ; ulimit -f 1200; exec "$0"`];
    const app=await f.server(bucket,{BASINSYNC_ENGINE:"redb",BASINSYNC_SCRATCH_DIR:`${f.artifacts}/limited`,RUST_LOG:"warn"},undefined,undefined,limited);
    let taken=0;const more=async(url:string)=>(await commit(url,`flow-${taken}-${"x".repeat(140)}`,new Uint8Array(),1n)).status;
    while(await more(app.url)===201)assert(++taken<5000,"it never fills its disk");
    assert.equal(await within(app.process.exited,"it to stop",10000),1);
    // What was answered with an error may be there too.
    const {flows}=await f.recover(bucket,"sequential");assert([taken,taken+1].includes(Object.keys(flows).length));
    const next=await f.server(bucket);taken+=2;assert.equal(await more(next.url),201);await f.stop(next.process);
  });
  await scenario("0zg7","backup nodes, internal reservations, commitkernel, foreground progress, prefix-only eviction, interrupted root repair, and catch-up cost thresholds",async()=>{
  // Export and PUTs run outside preparation; foreground writes pass a paused backup.
  const bucket=await f.bucket(),entered=Promise.withResolvers<void>(),release=Promise.withResolvers<void>();let held=false;
  const proxy=f.relay(async(request,next)=>{
    if(request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.kernelHeap}young/`)&&!held){held=true;entered.resolve();await release.promise;}
    return next();
  });
  const app=await f.server(bucket,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},proxy);
  assert.equal((await commit(app.url,"kernel",new Uint8Array([1,2]),1n)).status,201);
  await within(entered.promise,"entered");
  assert.equal((await commit(app.url,"kernel",new Uint8Array([3,4]),2n)).status,201);
  release.resolve();
  const cp=await eventually(()=>latest(bucket),cp=>!!cp&&BigInt(cp.graph.milestone)>=3n);assert(cp);
  await eventually(async()=>JSON.stringify((await latest(bucket))!.graph),v=>v===JSON.stringify(cp.graph));
  await f.stop(app.process);
  const root=(await latest(bucket))!;
  assert.equal(root.metadata.engine,root.graph.image.engine);
  assert.equal(root.metadata.sha384,sha384(message(root.body)));
  // Some events only reserve, or only commit, what the backup needs.
  const listed=await committedObjects(f.s3,bucket,objectKeys.timeline);
  const keys=listed.map(o=>o.Key!).sort((a,b)=>Number(fromKey(a)-fromKey(b)));
  let reserved=false,committed=false;
  for(const key of keys){const r=await object(bucket,key);
    if(entriesAt(r.body).length===0&&eventTuples(r.body).every(t=>t[2]!=="sts/0/databasin/commitkernel"))reserved=true;
    if(eventTuples(r.body).some(t=>t[2]==="sts/0/databasin/commitkernel"))committed=true;
  }
  assert(reserved&&committed);
  const basin=await replay(f.s3,bucket,BigInt(root.graph.milestone));
  {
    for(const node of nodesOf(root.graph)){const r=await nodeObject(bucket,node);assert.equal(r.body.length,node.length);assert.equal(sha384(r.body),node.sha384);}
    const {milestone,tables}=await rowsOf(bucket,root);assert.equal(milestone,root.graph.milestone);sameRows(tables,basin);
  }
  const before=await f.recover(bucket,"sequential");
  assert(root.graph.changes.length>0,"a second backup has only what changed");
  for(const node of [root.graph.image.node,newest(root.graph)]){
    const stored=await nodeObject(bucket,node),bad=flipped(stored.body);
    // Without files that it can use, recovery uses an older anchor or the Timeline.
    for(const corrupt of [bad,bad.slice(1)]){
      await f.s3.send(new PutObjectCommand({Bucket:bucket,Key:stored.key,Body:corrupt,Metadata:stored.metadata}));
      const replayed=await f.recover(bucket,"sequential");assert.deepEqual([replayed.state,replayed.milestone,replayed.crc32c],[before.state,before.milestone,before.crc32c]);
    }
    await f.s3.send(new DeleteObjectCommand({Bucket:bucket,Key:stored.key}));
    await assert.rejects(()=>f.recover(bucket,"sequential"),"a missing file must fail the recovery");
    await f.s3.send(new PutObjectCommand({Bucket:bucket,Key:stored.key,Body:stored.body,Metadata:stored.metadata}));
  }
  // Evict only the covered prefix, preserving the backup's own reservation/commit suffix.
  for(const key of keys)if(fromKey(key)<=BigInt(root.graph.milestone))await f.s3.send(new DeleteObjectCommand({Bucket:bucket,Key:key}));
  const after=await f.recover(bucket,"bulk-parallel");assert.deepEqual(after.state,before.state);assert.equal(after.crc32c,before.crc32c);assert.equal(after.coordinate,before.coordinate);
  const recovered=await f.server(bucket);assert.equal((await epilogueStatus(recovered.url,"kernel")).latest!.viewpoint,2n);assert.equal((await commit(recovered.url,"kernel",new Uint8Array([5]),3n)).status,201);await f.stop(recovered.process);
  // A durable commitkernel survives loss of its root PUT reply and restart.
  const interrupted=await f.bucket();let reject=true;const attempted=Promise.withResolvers<void>();
  const broken=f.relay(async(request,next)=>{
    if(reject&&request.method==="PUT"&&new URL(request.url).pathname.startsWith(`/${interrupted}/${objectKeys.basinEpilogue}`)){attempted.resolve();return new Response("root unavailable",{status:500});}
    return next();
  });
  const first=await f.server(interrupted,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},broken);
  assert.equal((await commit(first.url,"interrupted",new Uint8Array([7]),1n)).status,201);await within(attempted.promise,"attempted");await f.stop(first.process);
  assert.equal(await latest(interrupted),null);
  const pending=await f.recover(interrupted,"sequential");assert(BigInt(pending.milestone)>=3n);
  reject=false;const restarted=await f.server(interrupted,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},broken);
  const repaired=await eventually(()=>latest(interrupted),Boolean);assert(repaired);
  // Shutdown drains uploads started in this window, so the count is settled.
  await Bun.sleep(150);await f.stop(restarted.process);
  assert.equal((await committedObjects(f.s3,interrupted,objectKeys.kernelHeap)).length,1,"bookkeeping must not recursively create backups");
  // Shutdown keeps the internal handler alive while a pinned image PUT is blocked.
  const draining=await f.bucket(),uploadEntered=Promise.withResolvers<void>(),uploadRelease=Promise.withResolvers<void>();let paused=false;
  const blocked=f.relay(async(request,next)=>{if(!paused&&request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.kernelHeap}young/`)){paused=true;uploadEntered.resolve();await uploadRelease.promise;}return next();});
  const closing=await f.server(draining,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},blocked);
  assert.equal((await commit(closing.url,"drain",new Uint8Array([8]),1n)).status,201);await within(uploadEntered.promise,"uploadEntered");
  const stopped=f.stop(closing.process);await Bun.sleep(50);assert.equal(closing.process.exitCode,null);uploadRelease.resolve();await stopped;
  assert(await latest(draining));assert.equal((await f.recover(draining,"sequential")).flows.drain,"1");
  // Independent processes may lose the Timeline race; their published roots stay gapless.
  const racing=await f.bucket(),seed=await f.server(racing);
  assert.equal((await commit(seed.url,"race",new Uint8Array([8]),1n)).status,201);await f.stop(seed.process);
  const competitors=await Promise.all([f.server(racing,{BASINSYNC_BACKUP_INTERVAL_MS:"200"}),f.server(racing,{BASINSYNC_BACKUP_INTERVAL_MS:"200"})]);
  await eventually(()=>latest(racing),Boolean);await Bun.sleep(250);
  const roots=await committedObjects(f.s3,racing,objectKeys.basinEpilogue);assert.equal(roots.filter(o=>o.Key!.startsWith(`${objectKeys.basinEpilogue}0y`)).length,1);
  // One that lost may be about to exit when it is told to stop.
  for(const app of competitors){app.process.kill("SIGINT");assert([0,1].includes(await within(app.process.exited,"exited")));}
  assert.equal((await f.recover(racing,"sequential")).flows.race,"1");
  // Ambiguous root replies are resolved by reading the immutable root back.
  const ambiguous=await f.bucket();let lost=0;
  const lose=f.relay(async(request,next)=>{const response=await next();if(request.method==="PUT"&&new URL(request.url).pathname.startsWith(`/${ambiguous}/${objectKeys.basinEpilogue}0y`)&&response.ok){lost++;await response.arrayBuffer();return new Response("lost reply",{status:503});}return response;});
  const uncertain=await f.server(ambiguous,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},lose);
  assert.equal((await commit(uncertain.url,"uncertain",new Uint8Array([9]),1n)).status,201);await eventually(()=>latest(ambiguous),Boolean);await f.stop(uncertain.process);assert.equal(lost,1);
  assert.equal((await f.recover(ambiguous,"sequential")).flows.uncertain,"1");
  // Restore uses whichever generation holds the image its root names.
  const kept=await latest(ambiguous);assert(kept);
  {
    const node=kept.graph.image.node,image=await nodeObject(ambiguous,node);assert.equal(sha384(image.body),node.sha384);
    await f.s3.send(new PutObjectCommand({Bucket:ambiguous,Key:nodeKey(node),Body:image.body,Metadata:image.metadata}));
    await f.s3.send(new PutObjectCommand({Bucket:ambiguous,Key:nodeKey(node,"old"),Body:new Uint8Array([1])}));
  }
  assert.equal((await f.recover(ambiguous,"sequential")).flows.uncertain,"1");
  // A corrupt newest file falls back to the older anchor once the Timeline alone cannot replace it.
  const layered=await f.bucket(),layers=await f.server(layered,{BASINSYNC_BACKUP_INTERVAL_MS:"30"});
  assert.equal((await commit(layers.url,"layered",new Uint8Array([1]),1n)).status,201);
  const older=await eventually(()=>latest(layered),Boolean);assert(older);
  assert.equal((await commit(layers.url,"layered",new Uint8Array([2]),2n)).status,201);const advanced=(await epilogueStatus(layers.url,"layered")).timelines.basin.milestone;
  const newer=await eventually(()=>latest(layered),cp=>!!cp&&BigInt(cp.graph.milestone)>=advanced);assert(newer);await f.stop(layers.process);
  const intact=await f.recover(layered,"sequential");assert.equal(intact.flows.layered,"2");
  const events=(await committedObjects(f.s3,layered,objectKeys.timeline)).map(o=>o.Key!);
  for(const key of events)if(fromKey(key)<=BigInt(older.graph.milestone))await f.s3.send(new DeleteObjectCommand({Bucket:layered,Key:key}));
  // Wrong bytes of the right length.
  const corrupt=async(node:Node)=>{const {body,key,metadata}=await nodeObject(layered,node);await f.s3.send(new PutObjectCommand({Bucket:layered,Key:key,Body:flipped(body),Metadata:metadata}));};
  const last=newest(newer.graph);
  // A read that fails proves nothing about the file, so recovery stops instead of falling back.
  const unreadable=f.relay(async(request,next)=>request.method==="GET"&&decodeURIComponent(new URL(request.url).pathname).includes(last.id)?new Response("unavailable",{status:500}):next());
  await assert.rejects(()=>f.recover(layered,"sequential",unreadable),"a failed read is not a mismatch");
  await corrupt(last);const fallback=await f.recover(layered,"sequential");
  assert.deepEqual([fallback.state,fallback.milestone,fallback.crc32c],[intact.state,intact.milestone,intact.crc32c]);
  const healed=await f.server(layered,{BASINSYNC_BACKUP_INTERVAL_MS:"30"});assert.equal((await commit(healed.url,"layered",new Uint8Array([3]),3n)).status,201);
  await eventually(()=>latest(layered),cp=>!!cp&&BigInt(cp.graph.milestone)>BigInt(newer.graph.milestone));await f.stop(healed.process);
  const stale=(await committedObjects(f.s3,layered,objectKeys.kernelHeap));
  for(const image of stale)await f.s3.send(new PutObjectCommand({Bucket:layered,Key:image.Key!,Body:new Uint8Array(image.Size!)}));
  await assert.rejects(()=>f.recover(layered,"sequential"),"no usable anchor and no complete Timeline");
  // Image upload failure cannot acknowledge a root; retry leaves foreground writes available.
  const failed=await f.bucket();let fail=true;const failure=Promise.withResolvers<void>();
  const badUpload=f.relay(async(request,next)=>{if(fail&&request.method==="PUT"&&new URL(request.url).pathname.includes(`/${objectKeys.kernelHeap}young/`)){fail=false;failure.resolve();return new Response("image unavailable",{status:500});}return next();});
  const retry=await f.server(failed,{BASINSYNC_BACKUP_INTERVAL_MS:"60"},badUpload);
  assert.equal((await commit(retry.url,"retry",new Uint8Array([1]),1n)).status,201);await within(failure.promise,"failure");
  assert.equal((await commit(retry.url,"retry",new Uint8Array([2]),2n)).status,201);const tip=(await epilogueStatus(retry.url,"retry")).timelines.basin.milestone;
  await eventually(()=>latest(failed),cp=>!!cp&&BigInt(cp.graph.milestone)>=tip);await f.stop(retry.process);
  // Whatever was promoted counts as present, over an absent or mismatched young object.
  for(const absent of [true,false]){
    const promoted=await f.bucket();let swapped:string|undefined;
    const swap=f.relay(async(request,next)=>{
      const response=await next(),key=decodeURIComponent(new URL(request.url).pathname.slice(promoted.length+2));
      if(request.method!=="PUT"||!key.startsWith(`${objectKeys.kernelHeap}young/`)||!response.ok||swapped)return response;
      await f.s3.send(new PutObjectCommand({Bucket:promoted,Key:key.replace("/young/","/old/"),Body:new Uint8Array([1])}));
      if(absent)await f.s3.send(new DeleteObjectCommand({Bucket:promoted,Key:key}));else await f.s3.send(new PutObjectCommand({Bucket:promoted,Key:key,Body:new Uint8Array([1,2])}));
      swapped=key;return response;
    });
    const present=await f.server(promoted,{BASINSYNC_BACKUP_INTERVAL_MS:"30",BASINSYNC_CLEANUP_INTERVAL_MS:"0"},swap);
    assert.equal((await commit(present.url,"promoted",new Uint8Array([1]),1n)).status,201);
    const presentRoot=await eventually(()=>latest(promoted),Boolean);assert(presentRoot);await f.stop(present.process);
    assert.equal(nodeKey(presentRoot.graph.image.node),swapped,"the first backup's root commits");
  }
  // A first event with one large row makes a large database, not a second server backup mode.
  const large=await f.bucket(),small=await f.bucket(),writer=await f.server(small);
  assert.equal((await commit(writer.url,"large",new Uint8Array([1]),1n)).status,201);await f.stop(writer.process);
  const plain=(await object(small,key(1n))).body,rows=rowsAt(plain);
  const padding:Named={id:"padding",content_length:1,reserved:"2026-01-01 00:00:00",etag:"",promoted:"",revision:crypto.randomUUID(),context:JSON.stringify({padding:"x".repeat(9*1024*1024)})};
  rows.edits.userspace_nodes={key:["id"],rows:[[null,padding]]};rows.state=new Basin().change(rows);
  const payload=withRows(plain,rows),range=manifestRange(payload)!;await f.s3.send(new PutObjectCommand({Bucket:large,Key:key(1n),Body:payload,IfNoneMatch:"*",Metadata:{coordinate:"0","base-crc32c":hex(0),crc32c:hex(append(0,trimMargins(payload))),"manifest-range":`bytes=${range.start}-${range.end-1}`}}));
  let largePuts=0,posts=0;
  const observing=f.relay(async(request,next)=>{const path=new URL(request.url).pathname;if(path.includes(`/${objectKeys.kernelHeap}young/`)){if(request.method==="POST")posts++;if(request.method==="PUT"&&Number(request.headers.get("content-length"))>8*1024*1024){largePuts++;assert.equal(request.headers.get("if-none-match"),"*");}}return next();});
  const big=await f.server(large,{BASINSYNC_BACKUP_INTERVAL_MS:"30"},observing);
  const largeRoot=await eventually(()=>latest(large),Boolean);assert(largeRoot);assert(largeRoot.graph.image.node.length>8*1024*1024);assert.equal(largePuts,1);assert.equal(posts,0);await f.stop(big.process);
  assert.equal((await f.recover(large,"sequential")).flows.large,"1");
  // A backup waits until catching up from the latest published one costs enough GETs or bytes.
  {
    const bucket=await f.bucket();
    const app=await f.server(bucket,{BASINSYNC_BACKUP_INTERVAL_MS:"30",BASINSYNC_BACKUP_MIN_GETS:"3",BASINSYNC_BACKUP_MIN_BYTES:String(2**40)});
    for(const v of [1n,2n])assert.equal((await commit(app.url,"gets",new Uint8Array([Number(v)]),v)).status,201);
    await Bun.sleep(300);
    assert.equal(await latest(bucket),null,"two events need fewer GETs than the threshold");
    assert.equal((await commit(app.url,"gets",new Uint8Array([2]),3n)).status,201);
    await eventually(()=>latest(bucket),cp=>!!cp&&BigInt(cp.graph.milestone)>=3n);
    await f.stop(app.process);
  }
  {
    const bucket=await f.bucket();
    const app=await f.server(bucket,{BASINSYNC_BACKUP_INTERVAL_MS:"30",BASINSYNC_BACKUP_MIN_GETS:"1000",BASINSYNC_BACKUP_MIN_BYTES:String(2**22)});
    assert.equal((await commit(app.url,"bytes",new Uint8Array([1]),1n)).status,201);
    await Bun.sleep(300);
    assert.equal(await latest(bucket),null,"a small event is fewer bytes than the threshold");
    const large=new Uint8Array(3*2**21);for(let i=0;i<large.length;i++)large[i]=(i*2654435761)>>>24;
    assert.equal((await commit(app.url,"bytes",large,2n)).status,201);
    await eventually(()=>latest(bucket),cp=>!!cp&&BigInt(cp.graph.milestone)>=2n);
    await f.stop(app.process);
  }
  });
}finally{await f.close();}
if(!report())process.exitCode=1;
