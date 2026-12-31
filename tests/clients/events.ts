import {createHash} from "node:crypto";
import assert from "node:assert/strict";
import { encode, toReference, type Reference } from "./flexbuffer";
import { all, at, readable, before, wrap, concat, nestedMessage, NESTED, MARGIN } from "./envbuf";
import { encode as lex } from "./lexidecimal";

export type Marker={viewpoint:string;sha384:string;blob:Uint8Array;edges:string[];context:Record<string,string>;covers:string;leases:Uint8Array[]|null};
export type FlowMarker={flow:string;marker:Marker};
export type BlobRange=FlowMarker&{offset:number;length:number};
const namespace="sync.memoremix.com",command="sts/0/databasin/commitflow",rows="sts/0/databasin/ingestrows";
export const manifestPath="sts/0/databasin/rangemanifest";

export function encodeTuples(commands:(unknown[]|{margin:Uint8Array})[],coordinate?:bigint):Uint8Array {
  const envelopes:Record<string,unknown>=Object.create(null),chunks:Uint8Array[]=[];let end=0,lastMargin:string|null=null;
  for(const tuple of commands){
    const margin=!Array.isArray(tuple),chunk=margin?wrap(tuple.margin,MARGIN):wrap(encode(tuple));end+=chunk.length;chunks.push(chunk);
    const key=lex(BigInt(end));
    if(margin){if(lastMargin!==null)delete envelopes[lastMargin];envelopes[key]=null;lastMargin=key;}
    else{envelopes[key]=tuple.slice(0,3);lastMargin=null;}
  }
  chunks.push(wrap(encode([Symbol.species,namespace,manifestPath,{envelopes,...(coordinate===undefined?{}:{coordinate})}])));return wrap(concat(chunks),NESTED);
}
/** An event of these markers, whose rows are of no database. */
export function encodeEvent(commands:Record<string,Marker>[],coordinate?:bigint):Uint8Array {
  const edits={rules:"1",milestone:"1",parent:null,state:{},schema:[],edits:{}};
  return encodeTuples([...commands.map(markers=>[Symbol.species,namespace,command,{markers}]),[Symbol.species,namespace,rows,edits]],coordinate);
}
/** The event with other rows, and each other envelope's bytes as they are, where its rows say they are. */
export function withRows(bytes:Uint8Array,edits:unknown):Uint8Array {
  const {content}=eventEnvelope(bytes),frames=all(content),at=frames.length-2;assert(frames[at].format!==MARGIN);
  const tuple=(n:number)=>toReference(new Uint8Array(frames[n].content).buffer).toObject() as any[],manifest=tuple(frames.length-1);assert.equal(tuple(at)[2],rows);
  const kept=content.subarray(0,frames[at].start),command=wrap(encode([Symbol.species,namespace,rows,edits])),envelopes={...manifest[3].envelopes};
  delete envelopes[lex(BigInt(frames[at].end))];envelopes[lex(BigInt(kept.length+command.length))]=[Symbol.species,namespace,rows];
  return wrap(concat([kept,command,wrap(encode([Symbol.species,namespace,manifestPath,{...manifest[3],envelopes}]))]),NESTED);
}
export function eventTuples(bytes:Uint8Array):unknown[][] {
  return readable(eventEnvelope(bytes).content).map(e=>toReference(new Uint8Array(e.content).buffer).toObject() as unknown[]).slice(0,-1);
}
function tuples(bytes:Uint8Array):{tuple:Reference;base:number}[] {
  const inner=all(eventEnvelope(bytes).content),frames=inner.filter(e=>e.format!==MARGIN);assert(frames.length>=2);
  assert.equal(inner.at(-1)!.end,frames.at(-1)!.end,"margins must be outside the event envelope");
  const refs=frames.map(e=>{assert.equal(e.format,5);return toReference(new Uint8Array(e.content).buffer);});
  const manifest=refs.pop()!;assert.equal(manifest.get(0).symbolValue(),Symbol.species);assert.equal(manifest.get(1).stringValue(),namespace);assert.equal(manifest.get(2).stringValue(),manifestPath);
  const index=manifest.get(3).get("envelopes").toObject() as Record<string,unknown>;
  let expected=refs.length;
  for(let n=0;n<inner.length&&inner[n].start<frames.at(-1)!.start;n++){
    if(inner[n].format===MARGIN&&inner[n+1].format!==MARGIN){assert.equal(index[lex(BigInt(inner[n].end))],null);expected++;}
  }
  assert.equal(Object.keys(index).length,expected);
  for(let n=0;n<refs.length;n++)assert.deepEqual(index[lex(BigInt(frames[n].end))],[Symbol.species,namespace,refs[n].get(2).stringValue()]);
  const commands=refs.map((tuple,n)=>({tuple,base:8+frames[n].contentStart}));
  commands.forEach(({tuple},n)=>{assert(tuple.isVector()&&tuple.length()===4);assert.equal(tuple.get(0).symbolValue(),Symbol.species);assert.equal(tuple.get(1).stringValue(),namespace);const path=tuple.get(2).stringValue();if(n+1===commands.length)assert.equal(path,rows);else assert(path===command||path==="sts/0/databasin/commitkernel");});return commands;
}
export function rangesAt(bytes:Uint8Array):BlobRange[] {
  const commands=tuples(bytes),entries:BlobRange[]=[];
  for(const {tuple,base} of commands){
    if(tuple.get(2).stringValue()!==command)continue;
    const markers=tuple.get(3).get("markers");assert(markers.isMap());
    for(const flow of Object.keys(markers.toObject() as object)){
      const marker=markers.get(flow),viewpoint=marker.get("viewpoint").stringValue(),sha384=marker.get("sha384").stringValue(),blob=marker.get("blob").blobValue();
      assert(viewpoint!==null&&sha384!==null&&blob!==null);
      const edges=marker.get("edges").toObject();assert(Array.isArray(edges)&&edges.every(e=>typeof e==="string"));
      const context=marker.get("context").toObject() as Record<string,string>;assert(context&&typeof context==="object"&&!Array.isArray(context)&&Object.values(context).every(v=>typeof v==="string"));
      const covers=marker.get("covers").stringValue();assert(covers!==null);
      const leases=marker.get("leases").toObject() as Uint8Array[]|null;assert(leases===null||[1,2].includes(leases.length));
      entries.push({flow,marker:{viewpoint,sha384,blob:new Uint8Array(blob),edges,context,covers,leases},offset:base+blob.byteOffset,length:blob.length});
    }
  }
  return entries;
}
export function entriesAt(bytes:Uint8Array):FlowMarker[]{return rangesAt(bytes).map(({flow,marker})=>({flow,marker}));}
export function markerAt(bytes:Uint8Array,flow:string,viewpoint?:string):Marker {
  const matches=entriesAt(bytes).filter(e=>e.flow===flow&&(viewpoint===undefined||e.marker.viewpoint===viewpoint));assert.equal(matches.length,1,"marker selector must identify one Viewpoint");return matches[0].marker;
}

export function commandFrames(bytes:Uint8Array) {
  return all(eventEnvelope(bytes).content).map(e=>({...e,start:e.start+8,contentStart:e.contentStart+8,end:e.end+8}));
}

export function eventEnvelope(bytes:Uint8Array) {
  const event=at(bytes,0);assert.equal(event.format,NESTED);
  let end=event.end;while(end<bytes.length){const margin=at(bytes,end);assert.equal(margin.format,MARGIN,"unexpected envelope after event");end=margin.end;}
  return event;
}
export function coordinateBytes(bytes:Uint8Array):Uint8Array {
  if(!(bytes[0]===0x65&&bytes[1]===0x6e&&bytes[2]===0x56))return bytes;
  const event=eventEnvelope(bytes);return event.end===bytes.length?bytes:bytes.subarray(0,event.end);
}
export function manifestRange(bytes:Uint8Array):{start:number;end:number}|null {
  if(!(bytes[0]===0x65&&bytes[1]===0x6e&&bytes[2]===0x56))return null;
  const event=eventEnvelope(bytes),frame=before(event.content,event.content.length);
  assert.equal(frame.format,5,"event must end with rangemanifest");assert.equal(toReference(new Uint8Array(frame.content).buffer).get(2).stringValue(),manifestPath);
  return {start:frame.start+8,end:frame.end+8};
}
export function entryDigest(bytes:Uint8Array):string {return createHash("sha384").update(coordinateBytes(bytes)).digest("hex");}
export function coordinateLength(bytes:Uint8Array):number {return coordinateBytes(bytes).length;}
export function trimMargins(bytes:Uint8Array):Uint8Array {eventEnvelope(bytes);return coordinateBytes(bytes);}
