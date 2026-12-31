import assert from "node:assert/strict";
import {DeleteObjectCommand,GetObjectCommand,HeadObjectCommand,PutObjectCommand} from "@aws-sdk/client-s3";
import {eventually,fixture} from "./analogue-fixture";
import {fromKey,key} from "./timeline";
import {decodeBulkOrder} from "./bulkorder";
import {trimMargins,coordinateLength} from "./events";
import {append,hex} from "./crc32c";
import { objectKeys } from "./object-keys";
import { passed } from "./scenarios";
import { committedKeys, committedObjects } from "./listing";
const f=await fixture("crc32c");
try {
  const bucket=await f.bucket(),prefix=[0],starts=[0],settings={BASINSYNC_BULK_TARGET_BYTES:"262144",BASINSYNC_BULK_MAX_AGE_MS:"100"};let coordinate=0,count=0;
  const app=await f.server(bucket,settings);
  let last=0n;for(let n=0;n<12;n++){last=await f.committed(app.url,"crc",new Uint8Array(1024).fill(n),BigInt(n+1));if(n===5)await f.archived(bucket,last);}
  await f.archived(bucket,last);await f.stop(app.process);
  // The events that index BulkOrders are among them.
  const timeline=async()=>Number((await committedKeys(f.s3,bucket,objectKeys.timeline)).map(fromKey).reduce((a,b)=>a>b?a:b));
  async function extend(){for(let n=count+1,through=await timeline();n<=through;n++){
    const response=await f.s3.send(new GetObjectCommand({Bucket:bucket,Key:key(BigInt(n))})),body=await response.Body!.transformToByteArray();
    assert.equal(response.Metadata!.coordinate,String(coordinate));assert.equal(response.Metadata!["base-crc32c"],hex(prefix[n-1]));
    prefix.push(append(prefix[n-1],trimMargins(body)));coordinate+=coordinateLength(body);starts[n]=coordinate;
    assert.equal(response.Metadata!.crc32c,hex(prefix[n]));count=n;
  }}
  await extend();
  async function verifyOrders(){
    const orders=(await f.archived(bucket,last,true)).map(order=>order.Key);assert(orders.length>1);
    for(const Key of orders){
      const response=await f.s3.send(new GetObjectCommand({Bucket:bucket,Key})),body=await response.Body!.transformToByteArray(),{index,range}=decodeBulkOrder(body),low=Number(index.lowest),high=low+index.ends.length;
      assert.equal(response.Metadata!["base-crc32c"],hex(prefix[low-1]));assert.equal(response.Metadata!.crc32c,hex(prefix[high-1]));
      assert.equal(append(prefix[low-1],body.subarray(0,range.start)),prefix[high-1]);
    }
  }
  await verifyOrders();
  for(const mode of ["sequential","bulk-parallel","range-prefetch","bidirectional"]){const recovered=await f.recover(bucket,mode);assert.equal(recovered.crc32c,hex(prefix[count]));}
  // A server's own backup, and what is left of the Timeline once it has evicted all that covers.
  const backing=await f.server(bucket,{...settings,BASINSYNC_BACKUP_INTERVAL_MS:"10"});last=await f.committed(backing.url,"crc",new Uint8Array([98]),13n);
  const [backup]=await eventually(()=>committedObjects(f.s3,bucket,objectKeys.basinEpilogue,{limit:1}),found=>found.length>0);
  await f.stop(backing.process);await extend();
  const {Metadata}=await f.s3.send(new HeadObjectCommand({Bucket:bucket,Key:backup.Key!})),covered=Number(Metadata!.milestone);
  assert.equal(Metadata!.crc32c,hex(prefix[covered]));assert.equal(Metadata!.coordinate,String(starts[covered]));
  for(let n=1;n<=covered;n++)await f.s3.send(new DeleteObjectCommand({Bucket:bucket,Key:key(BigInt(n))}));
  assert.equal((await f.recover(bucket,"bulk-parallel")).crc32c,hex(prefix[count]));
  const resumed=await f.server(bucket,settings);
  last=await f.committed(resumed.url,"crc",new Uint8Array([99]),14n);await f.archived(bucket,last,true);await f.stop(resumed.process);await extend();await verifyOrders();
  for(const mode of ["sequential","bulk-parallel","range-prefetch","bidirectional"])assert.equal((await f.recover(bucket,mode)).crc32c,hex(prefix[count]));
  const end=await f.s3.send(new GetObjectCommand({Bucket:bucket,Key:key(BigInt(count))})),body=await end.Body!.transformToByteArray();
  await f.s3.send(new PutObjectCommand({Bucket:bucket,Key:key(BigInt(count)),Body:body,Metadata:{...end.Metadata,crc32c:hex(prefix[count]^1)}}));
  await assert.rejects(()=>f.recover(bucket,"sequential"),/CRC32C/);
  passed("0zg4 timeline recovery", `independent cumulative CRC32C verification, Timeline and BulkOrder metadata, archive restart, seeding from a backup, continuation, and corrupt-checksum rejection. Artifacts: ${f.artifacts}`);
}finally{await f.close();}
