# Lucee S3 Extension

[![Java CI](https://github.com/lucee/extension-s3/actions/workflows/main.yml/badge.svg)](https://github.com/lucee/extension-s3/actions/workflows/main.yml)

Adds S3-compatible object storage support to Lucee via a Virtual File System (`s3://` paths) and a set of native `s3*()` functions. Works with AWS S3 and any S3-compatible provider including MinIO, Backblaze B2, Wasabi, Google Cloud Storage, and DigitalOcean Spaces.

- **Issues:** https://luceeserver.atlassian.net/issues/?jql=labels%20%3D%20s3
- **Docs:** https://docs.lucee.org/categories/s3.html

---

## Installation

Install via the Lucee Administrator under **Extension > Applications**, or declare it in `.CFConfig.json`:

```json
{
  "extensions": [
    {
      "id": "17AB52DE-B300-A94B-E058BD978511E39E",
      "name": "S3 Extension"
    }
  ]
}
```

Lucee 5.4 and 6.0 bundle v2 of the extension. v2 is a complete rewrite using the AWS SDK; older versions used jets3t which is no longer maintained. While backward compatibility has been maintained where possible, some code changes may be required when upgrading from v0.x.

---

## Configuration

Settings can be provided in three ways, applied in this order of precedence: **inline URL** > **Application.cfc** > **environment variables / system properties**. If no access key and secret are set, the AWS default credentials provider chain is used (for example an EC2 instance role).

### Application.cfc

```javascript
component {
    this.name = "myapp";

    this.vfs.s3.accessKeyId     = "my-access-key";
    this.vfs.s3.awsSecretKey    = "my-secret-key";
    this.vfs.s3.host            = "s3.amazonaws.com";   // omit for AWS default
    this.vfs.s3.defaultLocation = "us-east-1";

    // optional
    this.vfs.s3.pathStyleAccess = true;   // force path-style URLs (auto-detected for unknown hosts)
    this.vfs.s3.ssl             = true;   // false = plain HTTP (e.g. local MinIO without TLS)
    this.vfs.s3.acl             = "private";
    this.vfs.s3.cache           = createTimeSpan(0, 0, 0, 10); // default cache lifetime of the functions (see Caching and Timeouts)

    // HTTP connection pool (AWS SDK, per shared client / credential set)
    this.vfs.s3.pool = {
        maxConnections: 200,              // extension default is 128 (AWS SDK default is 50)
        connectionTimeout: 10000,         // ms to wait for a pool slot (default 10000)
        socketTimeout: 50000,             // ms read timeout on an active connection
        connectionMaxIdleMillis: 60000,   // discard idle pooled connections
        warnUtilization: 0.8              // log WARN at 80% utilization; 0 to disable
    };
}
```

### Environment Variables / System Properties

| Environment Variable          | System Property                  | Description                                      |
|-------------------------------|----------------------------------|--------------------------------------------------|
| `LUCEE_S3_ACCESSKEYID`        | `lucee.s3.accesskeyid`           | Access key ID                                    |
| `LUCEE_S3_SECRETACCESSKEY`    | `lucee.s3.secretaccesskey`       | Secret access key                                |
| `LUCEE_S3_HOST`               | `lucee.s3.host`                  | Custom endpoint host, e.g. `minio:9000`          |
| `LUCEE_S3_REGION`             | `lucee.s3.region`                | Region / location, e.g. `us-east-1`              |
| `LUCEE_S3_ACL`                | `lucee.s3.acl`                   | Default ACL, e.g. `public-read`                  |
| `LUCEE_S3_CACHEREGION`        | `lucee.s3.cacheregion`           | Cache bucket region lookups (`true`/`false`)     |
| `LUCEE_S3_PATHSTYLEACCESS`    | `lucee.s3.pathstyleaccess`       | Force path-style URLs (`true`/`false`)           |
| `LUCEE_S3_SSL`                | `lucee.s3.ssl`                   | Use HTTPS (`true`, default) or plain HTTP (`false`) |
| `LUCEE_S3_POOL_MAXCONNECTIONS` | `lucee.s3.pool.maxconnections`  | Max concurrent HTTP connections per S3 client (extension default: 128; AWS SDK default: 50) |
| `LUCEE_S3_POOL_CONNECTIONTIMEOUT` | `lucee.s3.pool.connectiontimeout` | Ms to wait for a connection from the pool (default: 10000) |
| `LUCEE_S3_POOL_SOCKETTIMEOUT` | `lucee.s3.pool.sockettimeout`    | Socket read timeout in ms (default: 50000) |
| `LUCEE_S3_POOL_CONNECTIONMAXIDLEMILLIS` | `lucee.s3.pool.connectionmaxidlemillis` | Idle connection TTL in ms (default: 60000) |
| `LUCEE_S3_POOL_WARNUTILIZATION` | `lucee.s3.pool.warnutilization` | Log when in-flight requests reach this fraction of `maxConnections` (default: 0.8; use `0` to disable) |
| `LUCEE_S3_MULTIPARTCOPYTHRESHOLD` | `lucee.s3.multipartCopyThreshold` | `s3Copy` / `s3Move` of objects larger than this (bytes) use a multipart copy (default and maximum: 5 GiB, the limit of a single copy request; below that the size of the source is looked up before every copy) |
| `LUCEE_S3_MULTIPARTCOPYPARTSIZE` | `lucee.s3.multipartCopyPartSize` | Part size of a multipart copy in bytes (default: 256 MiB, minimum 5 MiB; grows when the object would need more than 10,000 parts) |
| `LUCEE_S3_CACHE`              | `lucee.s3.cache`                 | Default cache lifetime of the functions in ms (default: 10000), used when neither the arguments nor the application define one |
| `LUCEE_S3_CACHE_MAXLIFETIME`  | `lucee.s3.cache.maxLifetime`     | Longest time in ms a cache entry is kept (default: 3600000), larger cache lifetimes are capped to it |
| `LUCEE_S3_BUCKETSUFFIXES`     | `lucee.s3.bucketsuffixes`        | JSON map of region to bucket name suffix, e.g. `{"eu-west-1":"-dr"}` (see [Bucket Name Suffix per Region](#bucket-name-suffix-per-region-dr-failover)) |
| `LUCEE_S3_BUCKETSUFFIXEXCLUDE` | `lucee.s3.bucketsuffixexclude`  | Comma separated bucket names (or `prefix*`) that never get a suffix |
| `LUCEE_S3_BUCKETPREFIXES`     | `lucee.s3.bucketprefixes`        | JSON map of region to bucket name prefix, e.g. `{"us-west-2":"livestock-"}` (see [Bucket Name Prefix per Region](#bucket-name-prefix-per-region)) |
| `LUCEE_S3_BUCKETPREFIXEXCLUDE` | `lucee.s3.bucketprefixexclude`  | Comma separated bucket names (or `prefix*`) that never get a prefix |
| `LUCEE_S3_LISTUPLOADSPAGESIZE` | `lucee.s3.listUploadsPageSize` | Rows per request of `s3ListMultipartUploads` (default: 1000) |
| `LUCEE_S3_LISTPARTSPAGESIZE`  | `lucee.s3.listPartsPageSize`     | Rows per request of `s3ListParts` (default: 1000) |
| `LUCEE_S3_BUCKETMAPPINGMISSINGREGION` | `lucee.s3.bucketmappingmissingregion` | `ignore`, `warn` (default) or `error`: what happens when a bucket prefix/suffix is configured but no region is known (see [Bucket Mapping without a Region](#bucket-mapping-without-a-region)) |

Pool messages are written to the S3 log channel (`s3` or `application`). When the pool is exhausted you get an ERROR with `Timeout waiting for connection from pool`; high utilization logs WARN at most once per minute.

### Caching and Timeouts

The extension caches bucket lists, exists answers, object info, listings used by the virtual file system and ACLs in memory. The timeouts of the extension:

| Setting | Scope | Meaning |
|---------|-------|---------|
| `pool.connectionTimeout` | client (all calls with the same configuration) | Ms to wait for a connection from the pool |
| `pool.socketTimeout` | client | Ms of inactivity on an open connection (also while reading the body of `s3Read` / `s3Download`) |
| `requestTimeout` argument | one call | Max ms for one S3 request including the retries of the SDK; a function that sends several requests (listing pages, batch delete, multipart) applies it to each request. Not set: no limit besides the pool settings |
| `timeout` / `cacheTimeout` arguments | one call | Lifetime in ms of the cached data the call may use |
| client lifetime | fixed | An SDK client is reused for 10 minutes, then replaced |

The cache lifetime of a call is taken in this order: the argument `cacheTimeout`, the argument `cache` (`false` is the same as `cacheTimeout=0`), the argument `timeout`, the application setting `cache` (`this.s3.cache` / `this.vfs.s3.cache`), the environment variable / system property `lucee.s3.cache`, 10000 ms. With `0` the call does not read from the cache and always asks S3.

There is one cache per credentials and host, whatever lifetime a call uses: a write, copy, move or delete through the extension removes the cached entries of that object for every later call. The cache lives in the memory of one server, a change made by another server or process is seen once the cached entry is older than the lifetime of the call. For checks that need the current state of S3 use `cacheTimeout=0`. Cache entries are kept at most `lucee.s3.cache.maxLifetime` (default 1 hour).

```javascript
// always ask S3, fail after 500 ms
exists = s3Exists(bucketName="my-bucket", objectName="lock.txt", cacheTimeout=0, requestTimeout=500);
// a large upload: no per call limit
s3Upload(bucketName="my-bucket", objectName="big.zip", source="/data/big.zip");
```

A timed out request throws `S3 request timed out after [N] ms`; `s3Exists` never answers `false` because of a timeout.

### AWS default credentials (EC2 instance role, ECS, profiles)

If no access key and secret are set (in the URL, Application.cfc, or `LUCEE_S3_*` environment variables), the extension uses the AWS SDK default credentials provider chain. That picks up credentials from, in order:

- `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (and optional `AWS_SESSION_TOKEN`)
- Java system properties `aws.accessKeyId` / `aws.secretKey`
- The `~/.aws/credentials` profile
- An ECS task role
- An EC2 instance role (instance profile)

Temporary credentials from a role are refreshed by the SDK. You can still set `host`, `defaultLocation`, `ssl`, `pathStyleAccess` and pool settings as usual, without setting a key.

This applies to `s3://` paths and to the `s3*()` functions. On a host that is not on AWS (for example a local MinIO server) you still need to set credentials; otherwise the first request fails with a message that no credentials were found in the chain.

Region is derived from a cached bucket lookup, an explicit `defaultLocation`, or from the endpoint host for **custom** providers (e.g. `s3.eu-central-1.wasabisys.com` → `eu-central-1`). AWS uses `getBucketLocation` per bucket when no cached region exists. Expired SDK clients are shut down when replaced so their HTTP connections are released back to the OS.

### Inline URL Credentials

Credentials can be embedded directly in the path:

```
s3://{accessKeyId}:{secretKey}@{host}/{bucket}/path/to/file.txt
s3://{accessKeyId}:{secretKey}:{region}@/{bucket}/path/to/file.txt
```

The host can be omitted for AWS S3:

```
s3://{accessKeyId}:{secretKey}@/{bucket}/path/to/file.txt
```

---

## Usage

### Virtual File System

With credentials configured (including an instance role or the AWS default chain), all standard Lucee file functions work against S3 using `s3:///` paths (three slashes — host is omitted, third slash starts the bucket):

```javascript
fileWrite("s3:///my-bucket/hello.txt", "Hello World");

content = fileRead("s3:///my-bucket/hello.txt");

exists = fileExists("s3:///my-bucket/hello.txt");

files = directoryList("s3:///my-bucket/", false, "query");

fileCopy("s3:///my-bucket/hello.txt", "s3:///other-bucket/hello.txt");

fileDelete("s3:///my-bucket/hello.txt");
```

### Native S3 Functions

The extension also provides native `s3*()` functions for S3-specific operations:

```javascript
// buckets
buckets = s3listBuckets();
objects = s3listBucket("my-bucket");
images  = s3listBucket(bucketName="my-bucket", prefix="images/"); // only keys that start with the prefix, filtered by S3

// read / write
content = s3read("my-bucket", "hello.txt");
binary  = s3readBinary("my-bucket", "image.png");
s3write("my-bucket", "hello.txt", "Hello World");

// copy / move / delete
s3copy("my-bucket", "hello.txt", "other-bucket", "copy.txt");
s3copy(srcBucketName="my-bucket", srcObjectName="hello.txt", trgBucketName="other-bucket", trgObjectName="old.txt", srcVersionId=versionId); // a specific version of the source
s3move("my-bucket", "hello.txt", "other-bucket", "moved.txt");
s3delete("my-bucket", "hello.txt");

// delete many objects with one call (1000 keys per request), an entry is a key or a struct with key and versionId
result = s3delete("my-bucket", ["a.txt", "b.txt", { key: "c.txt", versionId: "3HL4kqtJlcpXroDTDmJ" }]);
// result.deleted = the deleted keys (a missing key counts as deleted), result.errors = [ { key, versionId, code, message } ]
s3delete(bucketName="my-bucket", objectName=keys, throwOnError=true); // throws if at least one key could not be deleted

// metadata / ACL
meta = s3getMetaData("my-bucket", "hello.txt");
meta = s3getMetaData(bucket="my-bucket", object="hello.txt", acl=false); // one HEAD request, only needs s3:GetObject (no acl, owner or region keys)
// meta.headers has all response headers (x-amz-expiration, x-amz-restore, x-amz-server-side-encryption, ...), meta.metadata the user metadata
s3setMetaData("my-bucket", "hello.txt", { "x-custom-tag": "value" });
s3setMetaData(bucketName="my-bucket", objectName="hello.txt", metadata={ "other-tag": "v" }, merge=true); // keeps the existing user metadata and adds/overwrites the given keys (default: replace)
acl  = s3getACL("my-bucket", "hello.txt");

// URLs
url = s3generatePresignedUrl("my-bucket", "hello.txt", 3600);
url = s3generatePresignedUrl(bucket="my-bucket", object="hello.txt", expire=dateAdd("n", 5, now()), cacheControl="public, max-age=86400"); // also expires, contentLanguage, or responseHeaders={ "response-cache-control": "no-cache" } (other keys are sent as x-amz-meta- metadata)
// signed request headers: the client must send exactly these headers with the PUT
url = s3generatePresignedUrl(bucket="my-bucket", object="upload.png", httpMethod="PUT", expire=dateAdd("n", 15, now()), headers={ "Content-Type": "image/png", "x-amz-meta-owner": "42" }, acl="bucket-owner-full-control");
// browser upload with a presigned PUT: the page asks the server for the URL and PUTs the file to it
// the PUT must send exactly the signed headers (here Content-Type), and the bucket needs a CORS rule that allows
// PUT from the page's origin, for example AllowedOrigins ["https://www.example.com"], AllowedMethods ["PUT"], AllowedHeaders ["Content-Type"]
// fetch(url, { method: "PUT", body: file, headers: { "Content-Type": "image/png" } })
uri = s3generateUri("my-bucket", "hello.txt");
uri = s3generateUri(bucket="my-bucket", object="reports/2026 Q1.pdf", location="eu-west-1", encode=true); // no request: https://my-bucket.s3.eu-west-1.amazonaws.com/reports/2026%20Q1.pdf
info = s3ResolveBucket("my-bucket"); // bucket name and region the extension uses, no request (see Bucket Mapping without a Region)
```

### Multipart Uploads

Large files (or uploads directly from the browser) can be sent to S3 in parts, without passing the data through Lucee. Lucee starts the upload, hands out one presigned URL per part, and completes the upload with the ETags of the parts:

```javascript
// 1. start the upload (a missing bucket is not created)
uploadId = s3CreateMultipartUpload(bucket="my-bucket", objectName="videos/big.mp4", mimeType="video/mp4");

// 2. one presigned PUT URL per part (1 - 10000), every part except the last needs at least 5 MiB
urls = [];
loop from=1 to=partCount index="nr" {
	urls.append(s3generatePresignedUrl(bucket="my-bucket", object="videos/big.mp4", expire=dateAdd("n", 60, now()), uploadId=uploadId, partNumber=nr));
}
// the client PUTs every part to its URL and keeps the ETag response header of each part
// (in the browser the bucket CORS configuration must expose the "ETag" header)

// 3. complete the upload with the parts [{ partNumber, eTag }]
result = s3CompleteMultipartUpload(bucket="my-bucket", objectName="videos/big.mp4", uploadId=uploadId, parts=parts);
// result = { bucketName, objectName, eTag, versionId, location }

// or give up, the uploaded parts are removed
s3AbortMultipartUpload(bucket="my-bucket", objectName="videos/big.mp4", uploadId=uploadId, ignoreMissing=true);

// uploads that are neither completed nor aborted, and the parts of one upload
pending = s3ListMultipartUploads(bucket="my-bucket", prefix="videos/"); // objectName, uploadId, initiated, storageClass, owner, initiator
parts   = s3ListParts(bucket="my-bucket", objectName="videos/big.mp4", uploadId=uploadId); // partNumber, size, eTag, lastModified
```

`s3CreateMultipartUpload` also takes `acl`, `metadata`, `headers` (Cache-Control, Content-Disposition, ...) and `storageClass`; they are set when the upload starts, not on the parts.

With temporary credentials (instance or task role, `AWS_SESSION_TOKEN`) the part URLs carry the session token and stop working when that session expires, independent of `expire`; create the part URLs shortly before they are used. All functions of one upload must address the same bucket and region (same `location`).

An upload that is never completed or aborted keeps its parts on S3. Abort uploads you no longer need, list them with `s3ListMultipartUploads`, and add a bucket lifecycle rule with `AbortIncompleteMultipartUpload` (for example after 7 days) as a safety net.
`s3GenerateURI()` returns an unsigned URL, it only works for objects that can be read publicly (use `s3GeneratePresignedURL()` for private objects). For the types `virtualhost` and `path` it looks up the region of the bucket, unless `location` is passed. With `encode=true` the object name is encoded for the URL (default `false`, the name is used as is). For a host that does not start with `s3.` (MinIO, R2, ...) it returns a path style URL `[scheme]://[host]/[bucket]/[object]`. A bucket name with a dot in a `virtualhost` URL does not match the TLS certificate of AWS, use `type="path"` for such buckets.

### Browser Form Uploads (POST Policy)

`s3GeneratePostPolicy()` signs a POST policy, so a browser uploads a file directly to S3 with a plain HTML form. Unlike a presigned PUT URL, a POST policy can limit the size of the upload and let the browser pick the file name under a fixed prefix.

```javascript
policy = s3GeneratePostPolicy(
	bucket = "my-bucket",
	keyPrefix = "uploads/#session.userId#/",          // or objectName="uploads/avatar.png" for an exact key
	expireDate = dateAdd("n", 30, now()),               // default 1 hour, at most 7 days
	conditions = {
		contentType: { startsWith: "image/" },          // or an exact value like "image/png"
		contentLengthRange: [ 1, 5 * 1024 * 1024 ],     // bytes
		metadata: { owner: session.userId },            // sent as x-amz-meta-owner
		acl: "private",
		successActionStatus: 201                        // 200, 201 or 204 (default 204), or successActionRedirect: "https://..."
	}
);
// policy.url = the form action, policy.fields = the form fields (key first), policy.expiration
```

```html
<cfoutput>
<form action="#policy.url#" method="post" enctype="multipart/form-data">
	<cfloop collection="#policy.fields#" item="name">
		<input type="hidden" name="#encodeForHTMLAttribute(name)#" value="#encodeForHTMLAttribute(policy.fields[name])#">
	</cfloop>
	<input type="hidden" name="Content-Type" value="image/png"><!--- the form sets values constrained by startsWith --->
	<input type="file" name="file"><!--- the file must be the last field --->
	<button>Upload</button>
</form>
</cfoutput>
```

The same with JavaScript (`FormData`), with the fields serialized to the page as JSON:

```javascript
const data = new FormData();
for (const [name, value] of Object.entries(policy.fields)) data.append(name, value); // key first
data.append("Content-Type", file.type);
data.append("file", file); // last
const rsp = await fetch(policy.url, { method: "POST", body: data }); // the bucket CORS configuration must allow the page origin
```

Notes:

* The form must send every returned field with exactly that value, and only the extra fields allowed by `startsWith` conditions; otherwise S3 rejects the upload with 403 (`AccessDenied`). A file outside `contentLengthRange` fails with `EntityTooSmall` / `EntityTooLarge`.
* The bucket prefix/suffix of the region is added to the bucket name (url and policy), and the credential scope uses the region of the bucket (configured region, the cached bucket region, or a lookup).
* With temporary credentials (instance or task role, `AWS_SESSION_TOKEN`) the fields contain `x-amz-security-token`, and the form stops working when that session expires, independent of `expireDate`. Generate the policy when the page is rendered.
* The secret key is only used to sign; it is never part of the result.

## Bucket Name Suffix per Region (DR failover)

Cross-region replication (CRR) needs two buckets with different names, because bucket names are global. With a bucket suffix per region your code keeps using **one logical bucket name** and the extension adds the suffix of the effective region in one central place, right before the request is sent. Switching the region (for example to fail over to a replica region) then switches to the replica bucket, without touching the code.

Nothing is configured by default, so nothing changes unless you define a suffix. A [prefix per region](#bucket-name-prefix-per-region) works the same way and can be combined with the suffix.

```javascript
component {
    this.s3.accessKeyId     = "my-access-key";
    this.s3.awsSecretKey    = "my-secret-key";
    this.s3.defaultLocation = "eu-west-1";   // set the region together with the suffix, see below

    // region -> suffix
    this.s3.bucketSuffixes = { "eu-west-1": "", "eu-central-1": "-dr" };

    // optional: buckets that are not replicated and never get a suffix (exact name or prefix*)
    this.s3.bucketSuffixExclude = [ "shared-assets", "tmp-*" ];
}
```

Or with environment variables / system properties:

```bash
LUCEE_S3_REGION=eu-central-1
LUCEE_S3_BUCKETSUFFIXES={"eu-west-1":"","eu-central-1":"-dr"}
LUCEE_S3_BUCKETSUFFIXEXCLUDE=shared-assets,tmp-*
```

With the configuration above, in the region `eu-central-1` the call `S3Write( value="x", bucketName="invoices", objectName="a.txt" )` and `fileWrite( "s3:///invoices/a.txt", "x" )` write to the bucket `invoices-dr`.

**Where it can be configured** (each of the two settings is resolved independently, the most specific wins): environment variable / system property, then `this.s3` / `this.vfs.s3`, then a `this.vfs.s3.<mapping>` entry. A mapping with `bucketSuffixes = {}` has no suffix at all, which is the way to opt a whole mapping out.

```javascript
this.vfs.s3.archive = {
    accessKeyId: "...", awsSecretKey: "...", defaultLocation: "eu-central-1",
    bucketSuffixes: { "eu-central-1": "-archive" }   // overrides this.s3.bucketSuffixes for s3://archive@/...
};
```

**How the suffix is selected**

* This applies to all `s3*()` functions and to the bucket part of `s3://` paths.
* The effective region is the explicit `location`/`region` argument of a function (`S3CreateBucket`, `S3Write`), otherwise the region of the configuration (region of the `s3://` URL, `defaultLocation` of the mapping, `defaultLocation` of `this.s3`, or `LUCEE_S3_REGION`).
* A region without an entry gets no suffix, an entry with an empty string is the same thing.
* A bucket in `bucketSuffixExclude` never gets a suffix. This is the opt-out for buckets that are not replicated. There is no per call argument for this.
* The suffix is added once. Code always uses the logical name, bucket listings (`S3ListBuckets()`, `directoryList( "s3:///" )`) return the logical names and do not show buckets without the suffix of the effective region.
* A suffix can contain lowercase letters, digits, `.` and `-` (maximum 60 characters). An invalid definition throws an error, it is never ignored.

**Things to be aware of**

* Set the region together with the suffix. The suffix is selected with the configured region (or the explicit region argument), the extension does not look up the region of a bucket to select a suffix. Without a configured region, no suffix is added.
* Presigned URLs (`S3GeneratePresignedURL`) generated during a failover point to the suffixed bucket.
* Full bucket names that your application stored (in a database for example) are not rewritten. The `bucketName` in the info structures (`S3GetInfo`, `fileInfo`, ...) is the real bucket name.
* `application action="update" s3={...}` can not carry `bucketSuffixes` and `bucketSuffixExclude`, define them in `Application.cfc` (`this.s3`, `this.vfs.s3`) or with environment variables / system properties.

**AWS checklist for replicated buckets** (see [AWS: Replicating objects](https://docs.aws.amazon.com/AmazonS3/latest/userguide/replication.html))

* Versioning must be enabled on both buckets.
* If writes happen during a failover, you need two-way replication rules (one for each direction) and replica modification sync, so changes flow back after the failover.
* Existing objects are not replicated by a new rule, use S3 Batch Replication for them.
* Replication of delete markers is optional. Permanent deletes of a specific version are never replicated.
* Replication is asynchronous. With S3 Replication Time Control (RTC) 99.99% of the objects are replicated within 15 minutes, so the newest objects can be missing in the other bucket right after a failover.

## Bucket Name Prefix per Region

The prefix is the counterpart of the [bucket name suffix](#bucket-name-suffix-per-region-dr-failover): your code keeps using **one logical bucket name** and the extension adds the prefix of the effective region in the same central place, right before the request is sent. With the prefix `livestock-` for `us-west-2`, the bucket `susi` is the bucket `livestock-susi` on S3 when the effective region is `us-west-2`.

Nothing is configured by default, so nothing changes unless you define a prefix.

```javascript
component {
    this.s3.accessKeyId     = "my-access-key";
    this.s3.awsSecretKey    = "my-secret-key";
    this.s3.defaultLocation = "us-west-2";   // set the region together with the prefix

    // region -> prefix
    this.s3.bucketPrefixes = { "us-west-2": "livestock-" };

    // optional: buckets that never get a prefix (exact name or prefix*)
    this.s3.bucketPrefixExclude = [ "shared-assets", "tmp-*" ];
}
```

Or with environment variables / system properties:

```bash
LUCEE_S3_REGION=us-west-2
LUCEE_S3_BUCKETPREFIXES={"us-west-2":"livestock-"}
LUCEE_S3_BUCKETPREFIXEXCLUDE=shared-assets,tmp-*
```

With the configuration above `S3Write( value="x", bucketName="susi", objectName="a.txt" )` and `fileWrite( "s3:///susi/a.txt", "x" )` write to the bucket `livestock-susi`.

The prefix works exactly like the suffix:

* It is configured at the same places with the same precedence (environment variable / system property, then `this.s3` / `this.vfs.s3`, then `this.vfs.s3.<mapping>.bucketPrefixes`). `bucketPrefixes` and `bucketPrefixExclude` are resolved independently of each other and independently of the suffix settings. A mapping with `bucketPrefixes = {}` has no prefix, a mapping with `bucketPrefixes = {}` **and** `bucketSuffixes = {}` is not touched at all.
* The effective region, the region without an entry (or an entry with an empty string), the bucket listings that show logical names only, the presigned URLs and the `application action="update"` limitation are the same as for the suffix, see above.
* A bucket in `bucketPrefixExclude` never gets a prefix. This list is independent of `bucketSuffixExclude`: a bucket can be excluded from the prefix and still get the suffix and the other way around.
* A prefix can contain lowercase letters, digits, `.` and `-`, has to start with a letter or a digit (maximum 60 characters). An invalid definition throws an error, it is never ignored.
* The prefix is added once, code always uses the logical name.

**Prefix and suffix together:** when a region has both, the bucket on S3 is `prefix + bucket + suffix`. With `bucketPrefixes = { "us-west-2": "livestock-" }` and `bucketSuffixes = { "us-west-2": "-dr" }` the bucket `susi` is `livestock-susi-dr`. Bucket listings only show buckets that have the prefix and the suffix of the effective region (apart from the buckets in the exclude lists), with the logical name.

## Bucket Mapping without a Region

The prefix and the suffix are selected by the region of the call. When a prefix or a suffix is configured, but there is no region (no `location` argument, no `defaultLocation`, no `LUCEE_S3_LOCATION` / `LUCEE_S3_DEFAULTLOCATION` / `LUCEE_S3_REGION`), the bucket name can not be mapped and the name as used in the code is sent to S3. The setting `bucketMappingMissingRegion` defines what happens then:

| Value | Behaviour |
|-------|-----------|
| `ignore` | the unmapped name is used, no message |
| `warn` (default) | the unmapped name is used, a warning is written to the S3 log once per bucket |
| `error` | every function and every `s3://` access to such a bucket throws an exception before any request is sent (recommended for production) |

```javascript
this.s3.bucketMappingMissingRegion = "error"; // also this.vfs.s3 and this.vfs.s3.<mapping>
```

```bash
LUCEE_S3_BUCKETMAPPINGMISSINGREGION=error
```

A configured region that has no entry in the map is not a missing region: the bucket of that region has no prefix/suffix, nothing is logged. Buckets on the exclude lists are never reported.

How the mapping chooses the bucket: the region is the `location` argument of the call, else the configured region (`defaultLocation` of the mapping or of `this.s3`, then `LUCEE_S3_LOCATION`, `LUCEE_S3_DEFAULTLOCATION`, `LUCEE_S3_REGION`). The bucket on S3 is prefix + bucket + suffix of that region.

`s3ResolveBucket()` shows what the extension does with a bucket name, without sending a request and without credentials:

```javascript
info = s3ResolveBucket("invoices");
// { bucket:"invoices", remoteBucket:"invoices-dr", region:"eu-central-1", prefix:"", suffix:"-dr",
//   mapped:true, excluded:false, mappingActive:true, regionMissing:false }
info = s3ResolveBucket(bucket="invoices", location="eu-west-1"); // for another region
```

---

---

## Self-Hosted Providers (MinIO, LocalStack)

Self-hosted S3-compatible providers typically need two additional settings:

- **`pathStyleAccess = true`** — forces the SDK to use `host/bucket` URLs instead of `bucket.host`, which fails DNS resolution for non-AWS hostnames. Lucee automatically enables this for unrecognised hostnames, but you can set it explicitly to guarantee the behaviour.
- **`ssl = false`** — disables HTTPS for providers running over plain HTTP.

```javascript
this.vfs.s3.accessKeyId     = "minioadmin";
this.vfs.s3.awsSecretKey    = "minioadmin";
this.vfs.s3.host            = "minio:9000";
this.vfs.s3.defaultLocation = "us-east-1";
this.vfs.s3.pathStyleAccess = true;
this.vfs.s3.ssl             = false;
```

Equivalent via environment variables:

```
LUCEE_S3_ACCESSKEYID=minioadmin
LUCEE_S3_SECRETACCESSKEY=minioadmin
LUCEE_S3_HOST=minio:9000
LUCEE_S3_REGION=us-east-1
LUCEE_S3_PATHSTYLEACCESS=true
LUCEE_S3_SSL=false
```

---

## aws-cfml compatible client (S3Client)

The extension ships the component `org.lucee.extension.s3.S3Client`, a drop-in replacement for the S3 service of
[aws-cfml](https://github.com/jcberquist/aws-cfml) (`services/s3.cfc`, 1.36.1). Lucee deploys it to
`lucee-server/context/components/` when the extension is installed, so it is found without a mapping.

### Migration from aws-cfml

Only the creation of the object changes:

```
// before (aws-cfml)
aws = new path.to.awscfml.aws( awsKey = "...", awsSecretKey = "...", defaultRegion = "us-east-1" );
s3 = aws.s3;

// after
s3 = new org.lucee.extension.s3.S3Client( awsKey = "...", awsSecretKey = "...", defaultRegion = "us-east-1" );
// or with the AWS default credential chain (environment, profile, container task role, EC2 instance role)
s3 = new org.lucee.extension.s3.S3Client( defaultRegion = "eu-central-1" );
```

All 27 public methods of the aws-cfml S3 service exist with the same names, argument names and defaults, and return the
same struct: `statusCode` (string), `rawData`, `responseHeaders`, `responseTime`, `host`, `data` (parsed XML body) and
`error` on errors. Every method also accepts the per-call arguments `region` and `awsCredentials` (`{ awsKey, awsSecretKey, token }`).
`aws.s3.settings` is not supported.

```
r = s3.putObject( Bucket = "my-bucket", ObjectKey = "a.txt", FileContent = "hello", ContentType = "text/plain" );
if ( r.statusCode != 200 ) writeLog( r.error.Code );
r = s3.getObject( Bucket = "my-bucket", ObjectKey = "a.txt" );
link = "https://" & s3.generatePresignedURL( Bucket = "my-bucket", ObjectKey = "a.txt", Expires = 600 );
```

### Constructor

| Argument | Default | Description |
|---|---|---|
| `awsKey` (alias `accessKey`) | "" | access key id |
| `awsSecretKey` (alias `secretKey`) | "" | secret key; give both keys or none (only one of them throws) |
| `defaultRegion` (alias `region`) | "" | region; empty: `AWS_DEFAULT_REGION` (environment or system property), then the `region` of the profile (`AWS_PROFILE`) in the AWS config file, then `us-east-1` |
| `host` | "" | endpoint without scheme for S3 compatible providers (MinIO, ...); empty means AWS (`s3.<region>.amazonaws.com`) |
| `useSSL` | true | false for a plain HTTP endpoint |
| `defaultCharset` | "" | charset for string content of `putObject` (default UTF-8) and for `getObject` text |
| `errorListener` | | closure/UDF or component with `onS3Error( info )`, see below |
| `presignCredentials` | {} | `{ accessKey, secretKey }` used for presigned URLs and `getFormPostParams` instead of the client's credentials |
| `httpProxy` | {} | accepted for compatibility, not supported (a warning is logged) |

### Credentials

Without `awsKey`/`awsSecretKey` the component uses the AWS default credential chain of the AWS SDK
(`AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_SESSION_TOKEN`, the system properties `aws.accessKeyId`/`aws.secretAccessKey`,
the shared credentials and config files, container task role, EC2 instance role). Like aws-cfml, it never uses the
credentials of `this.s3` / `this.vfs.s3` or `LUCEE_S3_ACCESSKEYID` / `LUCEE_S3_SECRETACCESSKEY`. If no credentials are
found, the call returns `statusCode` "500".

### Errors and the error listener

S3 errors never throw. The response has the HTTP status in `statusCode`, the S3 error code in `error.Code` and
`data.Code` and the message in `error.Message`. HEAD requests (`getObjectMetadata`, `getBucketAccess`) have no
body, the code is derived from the status (`NotFound`, `NoSuchBucket`, `AccessDenied`). Errors without an HTTP
response (connection errors, timeouts, no credentials) return `statusCode` "500" and an empty `error.Code`.
Programming errors (missing arguments, an invalid `getBucketSetting` setting) still throw.

```
s3 = new org.lucee.extension.s3.S3Client( defaultRegion = "eu-central-1", errorListener = function( info ) {
	// info: operation, statusCode, errorCode, message, bucketName, objectName, exception (connection errors)
	writeLog( type = "error", text = "S3 #info.operation# failed: #info.errorCode# #info.message#" );
} );
```

The listener is called for every failed call except status 404 (`NoSuchKey`, `NotFound`, `NoSuchBucket`), which is
often used on purpose to check whether an object exists. An exception in the listener is logged and does not change the
response.

### Presigned URLs

`generatePresignedURL` and `generatePresignedURLForPart` return the URL without the scheme (prepend `https://`),
`Expires` is in seconds (default 300, at most 7 days). `generatePresignedURL` also accepts `params` (alias of
`queryParams`, e.g. `response-content-disposition`) and `method` (default GET). A URL signed with temporary credentials
(instance or task role) contains `X-Amz-Security-Token` and stops working when that session expires, independent of
`Expires`; use `presignCredentials` with long-term keys for longer-lived URLs.

### Notes

* `getObject` returns text for text content types (`text/*`, XML, JSON, ...) and binary otherwise, like cfhttp in
  aws-cfml; with `Charset` (or `defaultCharset`) the body is always returned as text in that charset.
* A bucket argument may contain a path (`"my-bucket/reports/2026"`); the path is put in front of the object keys and of
  the `Prefix` of the listings.
* With a custom `host` the requests use path style (`host/bucket/key`); for AWS virtual hosted style, or path style
  for bucket names with a dot (like aws-cfml).
* `listBucketV2`: `Marker` is sent as `start-after`, page with the returned `NextContinuationToken`.

### IAM permissions

Each method sends exactly one S3 request (`copyObject`: one request that reads the source); the component always
passes its region, so it never looks up a bucket location on its own.

| Method | IAM action |
|---|---|
| `listBuckets` | `s3:ListAllMyBuckets` |
| `listBucket`, `listBucketV2`, `getBucketAccess` | `s3:ListBucket` |
| `listBucketObjectVersions` | `s3:ListBucketVersions` |
| `listMultipartUploads` | `s3:ListBucketMultipartUploads` |
| `getBucketWebsite` / `putBucketWebsite` | `s3:GetBucketWebsite` / `s3:PutBucketWebsite` |
| `getBucketSetting` | the matching get action: `s3:GetBucketAcl`, `s3:GetBucketCORS`, `s3:GetLifecycleConfiguration`, `s3:GetBucketLocation`, `s3:GetBucketLogging`, `s3:GetBucketNotification`, `s3:GetBucketPolicy`, `s3:GetBucketTagging`, `s3:GetBucketRequestPayment`, `s3:GetBucketVersioning`, `s3:GetBucketWebsite` |
| `createBucket` / `deleteBucket` | `s3:CreateBucket` (plus `s3:PutBucketAcl` with `Acl`) / `s3:DeleteBucket` |
| `getObject`, `getObjectMetadata` | `s3:GetObject` (`s3:GetObjectVersion` with `VersionId`); `getObjectMetadata` needs neither `s3:GetObjectAcl` nor `s3:ListBucket` |
| `getObjectAcl` | `s3:GetObjectAcl` |
| `getObjectTagging` / `putObjectTagging` / `deleteObjectTagging` | `s3:GetObjectTagging` / `s3:PutObjectTagging` / `s3:DeleteObjectTagging` (the `...Version...` actions with `VersionId`) |
| `putObject`, `createMultipartUpload`, `putPart`, `completeMultipartUpload` | `s3:PutObject` (plus `s3:PutObjectAcl` with `Acl`) |
| `copyObject` | `s3:GetObject` on the source, `s3:PutObject` on the destination |
| `deleteObject`, `deleteMultipleObjects` | `s3:DeleteObject` (`s3:DeleteObjectVersion` with a version) |
| `generatePresignedURL`, `generatePresignedURLForPart`, `getFormPostParams` | no request; the signing credentials need the action of the signed request (e.g. `s3:GetObject`, `s3:PutObject`) |

For comparison, the `s3*()` functions of the extension: a bucket location lookup (`s3:GetBucketLocation`) happens
when no region is passed, the region of the bucket is not cached and no `defaultLocation` is configured; the default
`s3GetMetaData` also lists the object (`s3:ListBucket`) and reads its ACL (`s3:GetObjectAcl`), with `acl = false` it
makes a single HEAD request (`s3:GetObject`); `s3Delete` of a folder lists it (`s3:ListBucket`) and falls back to a
plain DeleteObject when listing is denied.

## Known Issues

Region support with non-AWS providers has some rough edges. Ongoing work is tracked in:
https://luceeserver.atlassian.net/browse/LDEV-4636


### Directory Buckets (S3 Express One Zone)

S3 Express One Zone directory buckets (names ending in `--x-s3`, for example `my-bucket--eun1-az1--x-s3`) can be used with the functions and with `s3://` paths like general purpose buckets. The SDK uses the zonal endpoint and creates and refreshes the session credentials of the directory bucket itself. Limitations:

* ACLs are not supported. `S3GetACL()`, `S3SetACL()`, `S3AddACL()` and the `acl` argument of writes, copies and `S3CreateBucket()` throw `ACLs are not supported on the directory bucket [...] (S3 Express One Zone)`. `S3GetMetaData()` with the default `acl=true` returns the metadata without an `acl` key.
* Directory buckets do not support versioning.
* The storage class of directory buckets is `EXPRESS_ONEZONE`.
* The bucket name must include the availability zone and the suffix `--x-s3`.
* A custom endpoint (`host`) replaces the zonal endpoint, so directory buckets need the default AWS endpoint.
* `S3CreateBucket()` does not create directory buckets, they need a bucket configuration with the zone.
