import { ListObjectsV2Command, type S3Client, type _Object } from "@aws-sdk/client-s3";

// VersityGW's POSIX backend lists an in-flight PUT as `.<name>.sgwtmp.<n>`
// beside its key; real S3 never lists an incomplete upload. Every LIST in the
// suites goes through this module (scripts/lint_tests.py enforces it).
const inFlight = /(^|\/)\.[^/]*\.sgwtmp\.\d+$/;

/**
 * Objects under a prefix whose uploads have completed, in key order. `limit`
 * stops after that many; `pageSize` sets each request's MaxKeys.
 */
export async function committedObjects(
  s3: S3Client, bucket: string, prefix: string,
  { limit, pageSize }: { limit?: number; pageSize?: number } = {},
): Promise<_Object[]> {
  const objects: _Object[] = [];
  let token: string | undefined;
  do {
    const page = await s3.send(new ListObjectsV2Command({
      Bucket: bucket, Prefix: prefix, ContinuationToken: token, MaxKeys: pageSize,
    }));
    objects.push(...(page.Contents ?? []).filter(o => !inFlight.test(o.Key!)));
    token = page.NextContinuationToken;
  } while (token && (limit === undefined || objects.length < limit));
  return limit === undefined ? objects : objects.slice(0, limit);
}

/** Keys under a prefix whose uploads have completed. */
export async function committedKeys(s3: S3Client, bucket: string, prefix: string): Promise<string[]> {
  return (await committedObjects(s3, bucket, prefix)).map(o => o.Key!);
}
