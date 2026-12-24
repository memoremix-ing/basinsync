// API keys and grants over HTTP: the key API, and the OpenFGA subset as its own SDK sees it.
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {GetObjectCommand} from "@aws-sdk/client-s3";
import {CredentialsMethod,OpenFgaClient,ClientWriteRequestOnDuplicateWrites,ClientWriteRequestOnMissingDeletes,ErrorCode,FgaApiAuthenticationError,FgaApiNotFoundError,FgaApiValidationError} from "@openfga/sdk";
import {fixture} from "./analogue-fixture";
import {form} from "./client";
import {committedObjects} from "./listing";
import {report,scenario} from "./scenarios";

const STORE="00000000000000000000000001",EVERY="datashed:default",tag="0zga";
const ADMIN="an administrator known to nobody else";
type Grant={relation:string;object:string};
type Key={id:string;name:string;attributes:Record<string,string>;expires:string|null;disabled:boolean;grants:Grant[]};
type Body={key:Key;keys:Key[];secret:string;error:string;timelines:{basin:{milestone:string}}};
const text=(wire:string)=>wire.startsWith("00")?wire.slice(1):wire; // JSON0
const f=await fixture("auth");
try{
  const bucket=await f.bucket(),environment={BASINSYNC_ADMIN_KEY:ADMIN,BASINSYNC_JET_LISTEN:"127.0.0.1:0"};
  const app=await f.server(bucket,environment);
  async function ask(method:string,path:string,body?:unknown,token:string|null=ADMIN){
    const headers:Record<string,string>=token===null?{}:{authorization:`Bearer ${token}`};
    const response=await fetch(`${app.url}/api/v0/keys${path}`,{method,headers,body:body===undefined?undefined:typeof body==="string"?body:JSON.stringify(body)});
    const answer=await response.json() as Body;
    assert.match(answer.timelines.basin.milestone,/^0x[0-9a-f]+$/);
    if(response.status===401)assert.equal(response.headers.get("www-authenticate"),"Bearer");
    return {status:response.status,...answer};
  }
  const create=async(fields:Partial<Key>)=>{const made=await ask("POST","",{name:"a key",...fields});assert.equal(made.status,201,JSON.stringify(made));return {...made,id:text(made.key.id)};};
  const status=(token:string,flow:string)=>fetch(`${app.url}/api/v0/epilogue/status?flow=${flow}`,{headers:{authorization:`Bearer ${token}`}}).then(r=>r.status);
  const client=(apiToken:string,storeId=STORE)=>new OpenFgaClient({apiUrl:`${app.url}/api/v0/openfga`,storeId,retryParams:{maxRetry:0},credentials:{method:CredentialsMethod.ApiToken,config:{token:apiToken}}});

  await scenario(tag,"keys are made, listed, changed, and deleted",async()=>{
    const grants=[{relation:"writer",object:"flow:one"},{relation:"reader",object:EVERY}];
    const made=await create({name:"00name",attributes:{team:"00x1"},expires:"2999-01-01T00:00:00Z",grants});
    assert.match(made.secret,new RegExp(`^bsk_${made.id}_[0-9a-f]{64}$`));
    assert.deepEqual({...made.key,grants:new Set(made.key.grants.map(g=>`${g.relation} ${g.object}`))},
      {id:made.key.id,name:"00name",attributes:{team:"00x1"},expires:"2999-01-01T00:00:00Z",disabled:false,grants:new Set(grants.map(g=>`${g.relation} ${g.object}`))});
    const other=await create({}),read=await ask("GET",`/${made.id}`);
    assert.deepEqual([read.status,read.key],[200,made.key]);
    assert(!JSON.stringify(await ask("GET","")).includes(made.secret),"a secret is shown once");
    assert.deepEqual((await ask("GET","")).keys.map(k=>text(k.id)),[made.id,other.id].sort());
    const changed=await ask("PATCH",`/${made.id}`,{grants:grants.slice(1)}),kept={...made.key,grants:grants.slice(1)};
    assert.deepEqual([changed.status,changed.key],[200,kept],"what is not named stays");
    assert.deepEqual((await ask("PATCH",`/${made.id}`,{attributes:{},expires:null})).key,{...kept,attributes:{},expires:null});
    assert.equal(await status(made.secret,"one"),200);
    assert.equal((await ask("DELETE",`/${made.id}`)).status,200);
    assert.equal(await status(made.secret,"one"),401);
    assert.deepEqual((await ask("GET","")).keys.map(k=>k.id),[other.key.id]);
  });
  await scenario(tag,"wrong requests change nothing",async()=>{
    const {id,key,secret}=await create({grants:[{relation:"writer",object:"flow:one"}]}),before=await ask("GET","");
    const many=(n:number)=>Array.from({length:n},(_,i)=>({relation:"reader",object:`flow:f${i}`}));
    const cases:[number,string,unknown][]=[
      [400,"invalid_request","{"],[400,"invalid_request",{secret:"mine"}],[400,"invalid_request",{name:1}],[400,"invalid_request",{name:"0"}],
      [400,"invalid_request",{grants:[{relation:"writer"}]}],[400,"invalid_request",{disabled:null}],
      [422,"invalid_key",{name:""}],[422,"invalid_key",{expires:"soon"}],[422,"invalid_key",{grants:many(101)}],
      [422,"invalid_key",{grants:[{relation:"owner",object:"flow:one"}]}],[422,"invalid_key",{grants:[{relation:"admin",object:"flow:one"}]}],
      [422,"invalid_key",{grants:[{relation:"writer",object:"flow:Upper"}]}],[422,"invalid_key",{grants:[...many(1),...many(1)]}],
    ];
    for(const [expected,error,fields] of cases)for(const [method,path] of [["PATCH",`/${id}`],["POST",""]]){
      const whole=method==="POST"&&typeof fields==="object"?{name:"a key",...fields}:fields,refused=await ask(method,path,whole);
      assert.deepEqual([refused.status,refused.error],[expected,error],`${method} ${JSON.stringify(fields).slice(0,99)}`);
    }
    assert.equal((await ask("POST","",{})).status,400,"a key needs a name");
    for(const path of ["/0000000000000000","/nonsense"])for(const method of ["GET","PATCH","DELETE"]){
      const refused=await ask(method,path,method==="PATCH"?{}:undefined);
      assert.deepEqual([refused.status,refused.error],[404,"key_not_found"]);
    }
    for(const [token,expected] of [[null,401],["bsk_unknown",401],[secret,403]] as const)for(const [method,path] of [["GET",""],["GET",`/${id}`],["POST",""],["DELETE",`/${id}`]] as const)
      assert.equal((await ask(method,path,method==="POST"?{name:"mine"}:undefined,token)).status,expected);
    const after=await ask("GET","");
    assert.deepEqual([after.keys,after.timelines],[before.keys,before.timelines],"nothing was journaled");
    assert.deepEqual((await ask("PATCH",`/${id}`,{name:key.name})).timelines,before.timelines,"nor is what changes nothing");
    assert.equal((await ask("PATCH",`/${id}`,{grants:many(99)})).status,200);
    assert.equal((await ask("DELETE",`/${id}`)).status,200);
  });
  await scenario(tag,"OpenFGA's own client writes, reads, and checks grants",async()=>{
    const fga=client(ADMIN),{id,secret}=await create({}),user=`key:${id}`;
    assert.equal((await fga.getStore()).id,STORE);
    const {authorization_models:[model]}=await fga.readAuthorizationModels();
    assert.deepEqual([model!.id,model!.type_definitions.map(t=>t.type)],[STORE,["key","datashed","flow"]]);
    assert.deepEqual((await fga.readAuthorizationModel({authorizationModelId:STORE})).authorization_model,model);
    const on=(object:string,relation="reader")=>({user,relation,object}),allowed=async(tuple:ReturnType<typeof on>,contextualTuples:ReturnType<typeof on>[]=[])=>(await fga.check({...tuple,contextualTuples})).allowed;
    const tuples=["flow:a","flow:b","flow:c"].map(object=>on(object));
    await fga.write({writes:tuples});
    assert.equal(await status(secret,"a"),200,"in effect once answered");
    await assert.rejects(fga.write({writes:[tuples[0]!,on("flow:d")]}),(error:unknown)=>error instanceof FgaApiValidationError&&error.apiErrorCode===ErrorCode.WriteFailedDueToInvalidInput);
    assert.equal(await status(secret,"d"),403,"all or nothing");
    await fga.write({writes:[tuples[0]!,on("flow:d")]},{conflict:{onDuplicateWrites:ClientWriteRequestOnDuplicateWrites.Ignore}});
    assert.equal(await status(secret,"d"),200);
    const pages:string[][]=[];let token:string|undefined;
    do{const page=await fga.read({user,object:"flow:"},{pageSize:3,continuationToken:token});pages.push(page.tuples.map(t=>t.key.object));token=page.continuation_token;}while(token&&pages.length<3);
    assert.deepEqual(pages,[["flow:a","flow:b","flow:c"],["flow:d"]]);
    assert.deepEqual((await fga.read({object:"flow:b",relation:"reader"})).tuples.map(t=>t.key.user),[user]);
    assert.deepEqual([await allowed(on("flow:a")),await allowed(on("flow:a","writer")),await allowed(on("flow:z"))],[true,false,false]);
    assert.equal(await allowed(on("flow:z"),[on(EVERY,"admin")]),true,"contextual tuples count, through the Datashed too");
    assert.equal(await status(secret,"z"),403,"but only for that check");
    await fga.write({writes:[on(EVERY,"writer")],deletes:tuples});
    assert.deepEqual([await allowed(on("flow:a")),await allowed(on("flow:z","appender")),await allowed(on(EVERY,"admin"))],[true,true,false]);
    await assert.rejects(fga.write({deletes:tuples}),FgaApiValidationError);
    await fga.write({deletes:tuples},{conflict:{onMissingDeletes:ClientWriteRequestOnMissingDeletes.Ignore}});
    for(const wrong of [on("flow:a","datashed"),on("flow:a","admin"),{...on("flow:a"),user:"key:0000000000000000"},{...on("flow:a"),user:EVERY},{user:EVERY,relation:"datashed",object:"flow:a"},on("other:a"),{...on("flow:e"),condition:{name:"c"}}])
      await assert.rejects(fga.write({writes:[wrong]}),FgaApiValidationError,JSON.stringify(wrong));
    await assert.rejects(client(ADMIN,"00000000000000000000000002").getStore(),FgaApiNotFoundError);
    await assert.rejects(client("bsk_unknown").getStore(),FgaApiAuthenticationError);
    await assert.rejects(client(secret).getStore(),FgaApiAuthenticationError,"only administrators");
  });
  await scenario(tag,"no key is stored or logged",async()=>{
    const {secret}=await create({grants:[{relation:"writer",object:EVERY}]});
    const body=form("kept",new TextEncoder().encode("blob"),0n);
    assert.equal((await fetch(`${app.url}/api/v0/epilogue`,{method:"PUT",body,headers:{authorization:`Bearer ${secret}`}})).status,201);
    await f.stop(app.process);
    const stored=await Promise.all((await committedObjects(f.s3,bucket,"")).map(async({Key})=>Buffer.from(await (await f.s3.send(new GetObjectCommand({Bucket:bucket,Key}))).Body!.transformToByteArray())));
    assert(stored.length>0);
    for(const kept of [secret.split("_")[2]!,ADMIN])assert(![...stored,readFileSync(app.log)].some(bytes=>bytes.includes(kept)));
  });
}finally{await f.close();}
if(!report())process.exitCode=1;
