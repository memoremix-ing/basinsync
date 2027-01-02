import { GetObjectCommand, type S3Client } from "@aws-sdk/client-s3";
import { toObject } from "./flexbuffer";
import { objectKeys } from "./object-keys";
import { tablesIn } from "./rows";

// What a backup's root names, as docs/basin-backup.md has it.
export type Node = { id: string; revision: string; length: number; sha384: string };
export type Graph = {
  milestone: string; coordinate: string; crc32c: string; parent: string;
  state: Record<string, { milestone: string; sha384: string }>;
  image: { engine: string; milestone: string; node: Node };
  changes: { milestone: string; node: Node }[];
};
export const nodesOf = (graph: Graph): Node[] => [graph.image.node, ...graph.changes.map(it => it.node)];
/** The only one that was made for this backup. */
export const newest = (graph: Graph): Node => nodesOf(graph).at(-1)!;
export const nodeKey = (node: Node, generation = "young") => `${objectKeys.kernelHeap}${generation}/${node.id}/${node.revision}`;
export async function nodeObject(s3: S3Client, Bucket: string, node: Node) {
  for (const generation of ["old", "young", "old"]) {
    const key = nodeKey(node, generation);
    try {
      const found = await s3.send(new GetObjectCommand({ Bucket, Key: key }));
      return { key, body: await found.Body!.transformToByteArray(), metadata: found.Metadata! };
    } catch (error) {
      if ((error as { $metadata?: { httpStatusCode?: number } }).$metadata?.httpStatusCode !== 404) throw error;
    }
  }
  throw Error("missing backup node");
}
/** The rows of a backup, by its root message. `path` is for the files that this takes. */
export async function tablesOf(s3: S3Client, bucket: string, root: Uint8Array, path: string) {
  const nodes = nodesOf(toObject(root) as Graph);
  const files = await Promise.all(nodes.map(node => nodeObject(s3, bucket, node)));
  return tablesIn(root, files.map(file => file.body), path);
}
