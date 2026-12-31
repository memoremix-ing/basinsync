import assert from "node:assert/strict";
import { all, before, concat, wrap, nestedMessage, NESTED, MARGIN } from "./envbuf";
import { encode, toReference, VT_VECTOR_UINT } from "./flexbuffer";
import { encode as lex, decode as unlex } from "./lexidecimal";
import {coordinateLength,trimMargins,eventEnvelope} from "./events";
import { objectKeys } from "./object-keys";
export {coordinateLength,trimMargins} from "./events";

export const bulkmanifestPath="sts/0/databasin/bulkmanifest";
// In a Flow's BulkOrders only: how many events in a row leave it at which strength, and rely on which leases, from the weakest to the strongest, if any.
export type Leases=[min:Uint8Array,max:Uint8Array]|null;
export type BulkIndex={lowest:bigint;ends:number[];coordinate:bigint;strengths?:[count:number,strength:Uint8Array][];leases?:[count:number,leases:Leases][]};
type Runs={counts:number[];shared:number[];suffixes:(Uint8Array|null)[]};
export function boundary(index:BulkIndex,n:number):number{return n===0?0:index.ends[n-1];}
export function key(lowest:bigint,highest:bigint,start:number,coordinate:bigint):string {
  assert(lowest>0n&&highest>lowest&&coordinate>=0n);assert(Number.isSafeInteger(start)&&start>=16&&start%8===0);const key=`${objectKeys.analogue}${lex(~lowest)}/${lex(~highest)}/v0/${start}/${coordinate}`;assert(key.length<=1024);return key;
}
export function fromKey(keyText:string):{lowest:bigint;highest:bigint;start:number;coordinate:bigint} {
  const prefix=objectKeys.analogue;assert(keyText.startsWith(prefix));const parts=keyText.slice(prefix.length).split("/");assert(parts.length===5&&parts[2]==="v0");
  const coordinate=BigInt(parts[4]),start=Number(parts[3]),lowest=~unlex(parts[0]),highest=~unlex(parts[1]);assert.equal(key(lowest,highest,start,coordinate),keyText);return {lowest,highest,start,coordinate};
}
export function encodeBulkOrder(lowest:bigint,events:Uint8Array[]):Uint8Array {
  assert(lowest>0n&&events.length>0);const ends:number[]=[];
  const coordinate=eventCoordinate(events[0])??0n;let end=0;const trimmed:Uint8Array[]=[];
  for(const event of events){eventEnvelope(event);const at=eventCoordinate(event);if(at!==undefined)assert.equal(at,coordinate+BigInt(end));assert(end%(2**(event[3]&31))===0,"event alignment incompatible with BulkOrder boundary");const bytes=trimMargins(event);trimmed.push(bytes);end+=bytes.length;ends.push(end);}
  const footer=wrap(encode([Symbol.species,"sync.memoremix.com",bulkmanifestPath,{lowest,ends,coordinate}]));
  return concat([...trimmed,footer]);
}
export function decodeBulkOrder(bytes:Uint8Array):{index:BulkIndex;events:Uint8Array[];range:{start:number;end:number}} {
  const frames=all(bytes),readable=frames.filter(e=>e.format!==MARGIN),footer=readable.pop()!;
  assert.equal(footer.format,5);const index=decodeManifest(footer.content);
  assert.equal(index.ends.at(-1),footer.start);assert.equal(readable.length,index.ends.length);
  const events=readable.map((frame,i)=>{assert.equal(frame.format,NESTED);assert.equal(frame.start,boundary(index,i));assert.equal(frame.end,index.ends[i]);return bytes.subarray(frame.start,frame.end);});
  events.forEach((event,i)=>{const at=eventCoordinate(event);if(at!==undefined)assert.equal(at,index.coordinate+BigInt(boundary(index,i)));assert.equal(coordinateLength(event),event.length,"archived events carry no trailing margin");});
  assert(frames.slice(readable.length+1).every(frame=>frame.format===MARGIN));
  assert.equal(before(bytes,footer.end).format,5);
  return {index,events,range:{start:footer.start,end:footer.end}};
}
export function decodeManifest(message:Uint8Array):BulkIndex {
  const tuple=toReference(new Uint8Array(message).buffer);
  assert.equal(tuple.length(),4);assert.equal(tuple.get(0).symbolValue(),Symbol.species);assert.equal(tuple.get(1).stringValue(),"sync.memoremix.com");assert.equal(tuple.get(2).stringValue(),bulkmanifestPath);
  assert.notEqual((tuple.get(3).get("ends") as any).valueType,VT_VECTOR_UINT);
  const {strengths,leases,...index}=tuple.get(3).toObject() as BulkIndex&{strengths?:Runs;leases?:Runs};
  assert.deepEqual(Object.keys(index).sort(),["coordinate","ends","lowest"]);
  assert(typeof index.coordinate==="bigint"&&index.coordinate>=0n&&typeof index.lowest==="bigint"&&index.lowest>0n&&index.ends.length>0);
  let previous=0;
  index.ends.forEach(end=>{assert(Number.isSafeInteger(end)&&end%8===0&&end>previous);previous=end;});
  assert.equal(strengths===undefined,leases===undefined);
  return strengths===undefined?index:{...index,strengths:decodeStrengths(strengths,index.ends.length),leases:decodeLeases(leases!,index.ends.length)};
}
// Each strength without what it has in common with one before.
const common=(a:Uint8Array,b:Uint8Array)=>{let n=0;while(n<Math.min(a.length,b.length)&&a[n]===b[n])n++;return n;};
function push(runs:Runs,strength:Uint8Array,last:Uint8Array):void {
  const shared=common(strength,last);runs.shared.push(shared);runs.suffixes.push(strength.slice(shared));
}
export function encodeStrengths(strengths:[number,Uint8Array][]):Runs {
  let last:Uint8Array=new Uint8Array();const runs:Runs={counts:[],shared:[],suffixes:[]};
  for(const [count,strength] of strengths){runs.counts.push(count);push(runs,strength,last);last=strength;}
  return runs;
}
// The weakest after the last run's that has any, and the strongest after that.
export function encodeLeases(leases:[number,Leases][]):Runs {
  let last:Uint8Array=new Uint8Array();const runs:Runs={counts:[],shared:[],suffixes:[]};
  for(const [count,given] of leases){
    runs.counts.push(count);
    if(given){push(runs,given[0],last);push(runs,given[1],given[0]);last=given[0];}
    else{runs.shared.push(0,0);runs.suffixes.push(null,null);}
  }
  return runs;
}
function readRuns(runs:Runs,width:number,events:number):[number,[number,Uint8Array|null][]][] {
  assert.deepEqual(Object.keys(runs).sort(),["counts","shared","suffixes"]);
  const {counts,shared,suffixes}=runs;
  assert(shared.length===counts.length*width&&suffixes.length===shared.length);
  assert(counts.every(count=>Number.isSafeInteger(count)&&count>0)&&shared.every(n=>Number.isSafeInteger(n)&&n>=0));
  assert(suffixes.every(suffix=>suffix===null||suffix instanceof Uint8Array));
  assert.equal(counts.reduce((sum,count)=>sum+count,0),events,"each event is in one run");
  return counts.map((count,i)=>[count,Array.from({length:width},(_,n)=>[shared[i*width+n],suffixes[i*width+n]])]);
}
function whole(last:Uint8Array,[shared,suffix]:[number,Uint8Array|null]):Uint8Array {
  assert(suffix!==null&&shared<=last.length);
  const strength=concat([last.subarray(0,shared),suffix]);
  assert(strength.length<=64&&common(strength,last)===shared,"strengths share all they can");
  return strength;
}
function decodeStrengths(runs:Runs,events:number):[number,Uint8Array][] {
  let last:Uint8Array|undefined;
  return readRuns(runs,1,events).map(([count,[given]])=>{
    const strength=whole(last??new Uint8Array(),given);
    assert(last===undefined||Buffer.compare(strength,last)>0,"strengths only rise");
    last=strength;return [count,strength];
  });
}
function decodeLeases(runs:Runs,events:number):[number,Leases][] {
  let last:Uint8Array=new Uint8Array(),before:Leases|undefined;
  return readRuns(runs,2,events).map(([count,given])=>{
    let leases:Leases=null;
    if(!given.every(([shared,suffix])=>shared===0&&suffix===null)){
      const min=whole(last,given[0]),max=whole(min,given[1]);
      assert(Buffer.compare(min,max)<=0,"the weakest is no stronger than the strongest");
      leases=[min,max];last=min;
    }
    const same=before!==undefined&&(leases&&before?leases.every((strength,i)=>Buffer.compare(strength,before![i])===0):leases===before);
    assert(!same,"each run differs from the last");
    before=leases;return [count,leases];
  });
}
export function eventCoordinate(bytes:Uint8Array):bigint|undefined {
  const frames=all(eventEnvelope(bytes).content),footer=frames.filter(e=>e.format!==MARGIN).at(-1)!;
  const tuple=toReference(new Uint8Array(footer.content).buffer);
  const coordinate=(tuple.get(3).toObject() as {coordinate?:bigint}).coordinate;
  if(coordinate!==undefined)assert(typeof coordinate==="bigint"&&coordinate>=0n);
  return coordinate;
}
