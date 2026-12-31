import { createHash, randomUUID } from "node:crypto";
import { parse, stringify } from "./json0";

export type Position = { viewpoint: bigint };
export type Timelines = { basin: { milestone: bigint } };
export type ApiResponse<T> = T & { timelines: Timelines };
export type CommitResponse = ApiResponse<Position>;
export type LatestMarker = Position & { covers: bigint; length: number; url?: string; headers?: Record<string,string> };
/** Where a branch came from, and which of the source's markers is kept for it, if it needs one. */
export type Origin = { source: string; milestone: bigint; base: bigint | null };
export type EpilogueStatus = ApiResponse<{
  latest: LatestMarker | null;
  origin: Origin | null;
}>;
export type ViewpointMismatch = ApiResponse<{ next: Position }>;
export type ApiError = ApiResponse<{ error: string; message: string; covers?: bigint; strength?: Uint8Array }>;
export type Action = {url:string;headers:Record<string,string>};
/** What a node's id is made of. */
export type Named = {auth:[height:number,version:number,token:Uint8Array];length:number};
/** What a client keeps of one allocation of a node. An edge has one to its child. */
export type Pointer = Named & {revision:string};
export type HeapNode = Named & {edges:Pointer[];context?:Record<string,string>};
/** A Flow, and how strong the leases of it are that something relies on, or the weakest and the strongest. */
export type Leases = [flow:string,both:Uint8Array]|[flow:string,min:Uint8Array,max:Uint8Array];
export const leases = (flow:string,min:Uint8Array,max=min):Leases => Buffer.compare(min,max)===0?[flow,min]:[flow,min,max];
export type Retainer = [version:0,kind:"stage",{flow:string;viewpoint:bigint}]|[version:0,kind:"lease",{flow:string;strength:Uint8Array}];
/** `roots` has indices into the retainers of its reservation. A node that is there already may be given by its pointer alone. */
export type Rooted = (HeapNode|Pointer & {edges:null}) & {roots:number[]};
export type RetainerError = {code:string;message:string;next?:Position;strength?:Uint8Array};
export type HeapResponse = ApiResponse<{
  retainers:Record<number,RetainerError>|null;
  errors:Record<number,{code:string;message:string}>|null;
  results:Record<number,{revision:string;actions:{write:Action|null;preview:Action|null;read:Action}}>|null;
}>;
/** Stage nodes for a Flow's next Viewpoint. */
export async function reserveHeap(url:string,flow:string,viewpoint:bigint,nodes:HeapNode[]):Promise<Response>{
  return reserve(url,[[0,"stage",{flow,viewpoint}]],nodes.map(node=>({roots:[0],...node})));
}
export async function reserve(url:string,retainers:Retainer[],nodes:Rooted[]):Promise<Response>{
  return fetch(`${url}/api/v0/userspace/heap/reserve`,{method:"POST",headers:{"content-type":"application/json"},body:stringify({retainers,nodes}),signal:AbortSignal.timeout(30_000)});
}
export type Resolutions = ApiResponse<{results:{actions:{preview:Action;read:Action}}[]}>;
/** Ask for URLs of the nodes that pointers name. */
export async function resolvePointers(url:string,nodes:Pointer[],headers:Record<string,string>={}):Promise<Response>{
  return fetch(`${url}/api/v0/userspace/heap/resolve`,{method:"POST",headers:{"content-type":"application/json",...headers},body:stringify({nodes}),signal:AbortSignal.timeout(30_000)});
}
/** Keeps the revisions that reservations return. */
export function allocations(){
  const known=new Map<string,string>(),key=({auth,length}:Named)=>stringify({auth,length});
  return {
    keep(nodes:readonly Named[],{results}:HeapResponse){for(const [at,{revision}] of Object.entries(results??{}))known.set(key(nodes[Number(at)]!),revision);},
    /** A pointer to a node's last allocation, or to one that never was. */
    to:(node:Named):Pointer=>({auth:node.auth,length:node.length,revision:known.get(key(node))??randomUUID()}),
  };
}
export async function parseResponse<T>(response: Response): Promise<T> {
  return parse<T>(await response.text());
}
export const sha384 = (blob: Uint8Array): string =>
  createHash("sha384").update(blob).digest("hex");

export type CommitDetails = { flow: string; viewpoint: bigint; sha384: Uint8Array; edges: Pointer[]; context: Record<string,string>; covers: bigint; leases: Leases|null };
export const sha384Bytes = (blob: Uint8Array): Uint8Array =>
  new Uint8Array(createHash("sha384").update(blob).digest());

export function form(flow: string, blob: Uint8Array, viewpoint: bigint, digest = sha384Bytes(blob), edges: Pointer[] = [], context: Record<string,string> = {}, covers = 0n, leases: Leases|null = null): FormData {
  const data = new FormData();
  data.set("details", stringify({ flow, viewpoint, sha384: digest, edges, context, covers, leases } satisfies CommitDetails));
  data.set("blob", new Blob([new Uint8Array(blob)]), "marker");
  return data;
}

export async function commit(url: string, flow: string, blob: Uint8Array, viewpoint: bigint, digest?: Uint8Array, edges: Pointer[] = [], context: Record<string,string> = {}, covers = 0n, leases: Leases|null = null): Promise<Response> {
  return fetch(`${url}/api/v0/epilogue`, { method: "PUT", body: form(flow, blob, viewpoint, digest, edges, context, covers, leases), signal: AbortSignal.timeout(30_000) });
}

export async function epilogueStatus(url: string, flow: string): Promise<EpilogueStatus> {
  const response = await fetch(`${url}/api/v0/epilogue/status?${new URLSearchParams({ flow })}`, { cache: "no-store", signal: AbortSignal.timeout(30_000) });
  if (!response.ok) throw new Error(`status: ${response.status} ${await response.text()}`);
  return parseResponse<EpilogueStatus>(response);
}

export async function latestBlob(marker:LatestMarker):Promise<Uint8Array>{
  if(marker.length===0)return new Uint8Array();
  if(!marker.url||!marker.headers)throw new Error("missing marker GET capability");
  const response=await fetch(marker.url,{headers:marker.headers,signal:AbortSignal.timeout(30_000)});
  if(response.status!==(marker.headers.Range?206:200))throw new Error(`marker GET: ${response.status}`);
  const blob=new Uint8Array(await response.arrayBuffer());
  if(blob.length!==marker.length)throw new Error("marker GET length mismatch");
  return blob;
}
