// Reads of Flows by a client that browsers can use, with links to a real S3 server.
import assert from "node:assert/strict";
import {PutObjectCommand} from "@aws-sdk/client-s3";
import {RSocket,type Payload} from "../../rsocket/typescript/socket";
import {eventually,fixture,within} from "./analogue-fixture";
import {fromKey} from "./bulkorder";
import {commit,epilogueStatus,form,leases,parseResponse,reserve,type ApiError,type CommitResponse,type Edge,type HeapResponse,type Retainer,type Rooted} from "./client";
import {all,concat,nestedMessage,wrap,NESTED} from "./envbuf";
import {encode,toObject} from "./flexbuffer";
import {decode as unlex,encode as lex} from "./lexidecimal";
import {report,scenario} from "./scenarios";

const tag="0zgb",ADMIN="an administrator known to nobody else";
type Link={url:string;headers:Record<string,string>};
type Observed={timelines:{basin:{milestone:string}}};
type Reply=Observed&{error:{code:string}|null;after:string;through:string;events:Uint8Array|null;link:Link|null;latest:{milestone:string;update:Uint8Array;strength:Uint8Array}|null};
type Range={flow:string;after?:number;through?:number|null;tail?:boolean};
const tuple=(command:string,query:unknown):Payload=>({metadata:null,data:encode([Symbol.species,"sync.memoremix.com",`sts/0/databasin/${command}`,query])});
const text=new TextEncoder(),none=async function*():AsyncGenerator<Payload>{};

async function connect(url:string,key?:string):Promise<RSocket>{
  const metadata=key===undefined?null:new Uint8Array([0x81,...text.encode(key)]);
  return RSocket.connect(`${url.replace("http","ws")}/api/v0/rsocket`,{setup:{metadataMime:"message/x.rsocket.authentication.v0",payload:{metadata,data:new Uint8Array()}}});
}
/** The payloads of one stream, asked for one at a time. */
async function* stream(socket:RSocket,request:Payload):AsyncGenerator<Reply,undefined>{
  for await(const {data} of socket.requestStream(request,1))yield toObject<Reply>(data);
}
const readflow=({flow,after=0,through=null,tail=false}:Range)=>tuple("readflow",{flow,after:lex(BigInt(after)),through:through===null?null:lex(BigInt(through)),tail});
const get=(link:Link,headers=link.headers)=>fetch(link.url,{headers});
/** The events of a payload, each as its number, wherever they are. */
async function events(reply:Reply):Promise<number[]>{
  let feed=reply.events??new Uint8Array();
  if(reply.link){
    const response=await get(reply.link);assert.equal(response.status,206,await response.clone().text());
    feed=new Uint8Array(await response.arrayBuffer());
  }
  const found=all(feed).map(frame=>nestedMessage(feed.slice(frame.start,frame.end)));
  assert.equal(unlex(reply.through)-unlex(reply.after),BigInt(found.length));
  return found.map(content=>content[8]!);
}
const level=(n:number)=>new Uint8Array([n]);
/** Append events numbered from `from` to `to`, in one request. */
async function append(socket:RSocket,flow:string,from:number,to:number,size=1000,strength=level(7)):Promise<void>{
  const numbers=Array.from({length:to-from+1},(_,i)=>from+i),id=(n:number)=>text.encode(n===0?"":`u${n}`);
  const feed=concat(numbers.map(n=>wrap(wrap(new Uint8Array(size).fill(n)),NESTED)));
  const deltas={[flow]:{milestone:lex(BigInt(from-1)),updates:[from-1,to].map(id),events:feed,leases:leases(flow,strength),strength}};
  const [answer]=await Array.fromAsync(socket.requestChannel(tuple("deltaflow",{deltas}),none()));
  assert.equal(toObject<Reply>(answer!.data).error,null);
}
const upTo=(from:number,to:number)=>Array.from({length:to-from},(_,i)=>from+i+1);

const f=await fixture("reads");
async function served(environment:Record<string,string>={}){
  const bucket=await f.bucket();
  return {...await f.server(bucket,{BASINSYNC_BACKUP_INTERVAL_MS:"50",BASINSYNC_BULK_TARGET_BYTES:"3000",...environment}),bucket};
}
/** Commit a marker that covers events of its Flow. */
async function covering(url:string,flow:string,blob:Uint8Array,viewpoint:bigint,covers:bigint,edges:Edge[]=[]):Promise<Response>{
  const response=await commit(url,flow,blob,viewpoint,undefined,edges,{},covers);
  assert.equal(response.status,201,await response.clone().text());return response;
}
try{
  await scenario(tag,"ranges come from links and feeds alike",async()=>{
    const app=await served();
    assert.equal((await commit(app.url,"flow",new Uint8Array(),1n)).status,201);
    const socket=await connect(app.url),first=async(range:Range)=>(await stream(socket,readflow(range)).next()).value as Reply;
    for(const from of [1,5,9])await append(socket,"flow",from,from+3);
    const {link}=await eventually(()=>first({flow:"flow",after:1,through:2}),reply=>reply.link!==null);assert(link);
    let links=0;
    for(const [after,through] of [[0,null],[1,2],[2,11],[7,null],[12,null],[3,3]] as const){
      const got:number[]=[];
      for await(const reply of stream(socket,readflow({flow:"flow",after,through}))){
        assert.deepEqual([reply.error,Number(unlex(reply.after))],[null,after+got.length]);
        assert.deepEqual([Number(unlex(reply.latest!.milestone)),Buffer.from(reply.latest!.update).toString(),[...reply.latest!.strength]],[12,"u12",[7]]);
        got.push(...await events(reply));links+=Number(reply.link!==null);
      }
      assert.deepEqual(got,upTo(after,through??12));
    }
    assert(links>0);
    // The signature is for these headers alone, and for the object as it was.
    const {Range:_,...whole}=link.headers;
    for(const headers of [whole,{...link.headers,Range:"bytes=0-"},{...link.headers,"If-Match":"\"other\""}])assert.equal((await get(link,headers)).status,403);
    const Key=decodeURIComponent(new URL(link.url).pathname).slice(app.bucket.length+2);
    await f.s3.send(new PutObjectCommand({Bucket:app.bucket,Key,Body:new Uint8Array(4000)}));
    assert.equal((await get(link)).status,412);
    for(const [range,code] of [[{flow:"nowhere"},"flow_not_found"],[{flow:"flow",after:13},"conflict"],[{flow:"Flow"},"malformed"]] as const)
      assert.equal((await first(range)).error?.code,code);
    socket.close();await f.stop(app.process);
  });
  await scenario(tag,"a tail has each event once, until its grant goes",async()=>{
    const app=await served({BASINSYNC_ADMIN_KEY:ADMIN}),headers={authorization:`Bearer ${ADMIN}`};
    assert.equal((await fetch(`${app.url}/api/v0/epilogue`,{method:"PUT",body:form("flow",new Uint8Array(),1n),headers})).status,201);
    const keys=async(method:string,path:string,body:unknown)=>{const response=await fetch(`${app.url}/api/v0/keys${path}`,{method,headers,body:JSON.stringify(body)});assert(response.ok);return await response.json() as {key:{id:string};secret:string};};
    const {key,secret}=await keys("POST","",{name:"a reader",grants:[{relation:"reader",object:"flow:flow"}]});
    const writer=await connect(app.url,ADMIN),reader=await connect(app.url,secret);
    const tail=stream(reader,readflow({flow:"flow",tail:true})),got:number[]=[];
    assert.deepEqual(await events((await tail.next()).value!),[],"it says at once that there is nothing");
    for(let from=1;from<=30;from+=3){
      await append(writer,"flow",from,from+2,from===16?500_000:1000);
      while(got.length<from+2)got.push(...await events((await within(tail.next(),"an event",15000)).value!));
    }
    assert.deepEqual(got,upTo(0,30));
    const last=tail.next();
    await keys("PATCH",`/${key.id.replace(/^00/,"0")}`,{grants:[]});
    assert.equal((await within(last,"the refusal",15000)).value!.error?.code,"forbidden");
    assert.equal((await tail.next()).done,true);
    writer.close();reader.close();await f.stop(app.process);
  });
  await scenario("0zgc heap leases","leases keep nodes, whatever later markers cover",async()=>{
    const app=await served({BASINSYNC_CLEANUP_INTERVAL_MS:"20"});
    assert.equal((await commit(app.url,"flow",new Uint8Array(),1n)).status,201);
    const nodes=["used","kept"].map(name=>({roots:[0],auth:[0,0,text.encode(name)] as [number,number,Uint8Array],length:name.length,edges:[]}));
    const lease=(n:number):Retainer=>[0,"lease",{flow:"flow",strength:level(n)}];
    const reserved=async(retainer:Retainer,wanted:Rooted[]=nodes)=>{
      const response=await reserve(app.url,[retainer],wanted);assert.equal(response.status,200);
      return parseResponse<HeapResponse>(response);
    };
    const {results}=await reserved(lease(7));
    const stored=await Promise.all(nodes.map(async(_,at)=>{
      const {write,preview,read}=results![at].actions;
      const put=await fetch(write!.url,{method:"PUT",headers:write!.headers,body:["used","kept"][at]!});assert(put.ok);
      return async()=>(await Promise.all([preview!,read].map(async link=>(await get(link)).status))).includes(200);
    }));
    const [used,kept]=[stored[0]!,stored[1]!],socket=await connect(app.url);
    await append(socket,"flow",1,2);
    await append(socket,"flow",3,3,1000,level(8));
    // Neither a marker that covers what relied on both, nor its sweep, ends the lease.
    assert((await used())&&(await kept()));
    const second=await covering(app.url,"flow",new Uint8Array(),2n,3n,[{auth:nodes[1]!.auth,length:nodes[1]!.length}]);
    const committed=(await parseResponse<CommitResponse>(second)).timelines.basin.milestone;
    await eventually(()=>epilogueStatus(app.url,"flow"),status=>status.timelines.basin.milestone>committed);
    assert.equal((await epilogueStatus(app.url,"flow")).latest!.covers,3n);
    for(const [covers,error] of [[2n,"covers_too_low"],[4n,"covers_too_high"]] as const){
      const refused=await commit(app.url,"flow",new Uint8Array(),3n,undefined,[],{},covers);assert.equal(refused.status,422);
      const answer=await parseResponse<ApiError&{latest?:bigint}>(refused);assert.deepEqual([answer.error,answer.covers??answer.latest],[error,3n]);
    }
    assert.equal((await reserved(lease(7))).retainers,null);assert((await used())&&(await kept()));
    // A node that is there is leased again by its id alone, for a marker with no edge to it.
    const known=[nodes[0]!,{auth:[0,0,text.encode("other")] as Edge["auth"],length:5}].map(({auth,length})=>({roots:[0],auth,length,edges:null}));
    const again=await reserved(lease(8),known);
    assert.deepEqual([again.results![0]!.actions.write,again.errors![1]!.code],[null,"node_unknown"]);
    const left=(n:number)=>commit(app.url,"flow",new Uint8Array(),3n,undefined,[],{},3n,leases("flow",level(n)));
    const weak=await left(7);assert.equal(weak.status,422);
    const {error,strength}=await parseResponse<ApiError>(weak);assert.deepEqual([error,strength],["lease_too_weak",level(8)]);
    assert.equal((await left(8)).status,201);
    socket.close();await f.stop(app.process);
  });
}finally{await f.close();}
if(!report())process.exitCode=1;
