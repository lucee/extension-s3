package org.lucee.extension.resource.s3;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.URL;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;

import org.lucee.extension.resource.s3.model.AbortMultipartUploadRequest;
import org.lucee.extension.resource.s3.model.AccessControlList;
import org.lucee.extension.resource.s3.model.AmazonClientException;
import org.lucee.extension.resource.s3.model.AmazonS3Exception;
import org.lucee.extension.resource.s3.model.AmazonServiceException;
import org.lucee.extension.resource.s3.model.AWSCredentials;
import org.lucee.extension.resource.s3.model.AWSSessionCredentials;
import org.lucee.extension.resource.s3.model.Bucket;
import org.lucee.extension.resource.s3.model.CannedAccessControlList;
import org.lucee.extension.resource.s3.model.CanonicalGrantee;
import org.lucee.extension.resource.s3.model.CompleteMultipartUploadRequest;
import org.lucee.extension.resource.s3.model.CompleteMultipartUploadResult;
import org.lucee.extension.resource.s3.model.CopyObjectRequest;
import org.lucee.extension.resource.s3.model.CopyObjectResult;
import org.lucee.extension.resource.s3.model.CopyPartRequest;
import org.lucee.extension.resource.s3.model.CopyPartResult;
import org.lucee.extension.resource.s3.model.CreateBucketRequest;
import org.lucee.extension.resource.s3.model.DeleteObjectsRequest;
import org.lucee.extension.resource.s3.model.DeleteObjectsRequest.KeyVersion;
import org.lucee.extension.resource.s3.model.DeleteObjectsResult;
import org.lucee.extension.resource.s3.model.EmailAddressGrantee;
import org.lucee.extension.resource.s3.model.GeneratePresignedUrlRequest;
import org.lucee.extension.resource.s3.model.GetObjectMetadataRequest;
import org.lucee.extension.resource.s3.model.GetObjectRequest;
import org.lucee.extension.resource.s3.model.Grant;
import org.lucee.extension.resource.s3.model.Grantee;
import org.lucee.extension.resource.s3.model.GroupGrantee;
import org.lucee.extension.resource.s3.model.Headers;
import org.lucee.extension.resource.s3.model.InitiateMultipartUploadRequest;
import org.lucee.extension.resource.s3.model.InitiateMultipartUploadResult;
import org.lucee.extension.resource.s3.model.ListMultipartUploadsRequest;
import org.lucee.extension.resource.s3.model.ListObjectsRequest;
import org.lucee.extension.resource.s3.model.ListPartsRequest;
import org.lucee.extension.resource.s3.model.ListVersionsRequest;
import org.lucee.extension.resource.s3.model.MultiObjectDeleteException;
import org.lucee.extension.resource.s3.model.MultipartUpload;
import org.lucee.extension.resource.s3.model.MultipartUploadListing;
import org.lucee.extension.resource.s3.model.ObjectListing;
import org.lucee.extension.resource.s3.model.ObjectMetadata;
import org.lucee.extension.resource.s3.model.Owner;
import org.lucee.extension.resource.s3.model.PartETag;
import org.lucee.extension.resource.s3.model.PartListing;
import org.lucee.extension.resource.s3.model.PartSummary;
import org.lucee.extension.resource.s3.model.Permission;
import org.lucee.extension.resource.s3.model.PutObjectRequest;
import org.lucee.extension.resource.s3.model.PutObjectResult;
import org.lucee.extension.resource.s3.model.S3Object;
import org.lucee.extension.resource.s3.model.S3ObjectSummary;
import org.lucee.extension.resource.s3.model.S3VersionSummary;
import org.lucee.extension.resource.s3.model.SSECustomerKey;
import org.lucee.extension.resource.s3.model.UploadPartRequest;
import org.lucee.extension.resource.s3.model.UploadPartResult;
import org.lucee.extension.resource.s3.model.VersionListing;
import org.lucee.extension.resource.s3.region.RegionFactory;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;

import lucee.commons.io.log.Log;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.ContentStreamProvider;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpFullRequest;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.http.auth.aws.signer.AwsV4FamilyHttpSigner;
import software.amazon.awssdk.http.auth.aws.signer.AwsV4HttpSigner;
import software.amazon.awssdk.http.auth.spi.signer.SignedRequest;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.utils.http.SdkHttpUtils;

/**
 * The S3 client of the extension, on top of the AWS SDK for Java v2 (LDEV-7160). One instance per configuration
 * (credentials, host, region, path style, ssl, pool settings) is pooled and reused; it holds one SDK client with its
 * own HTTP connection pool. The methods take and return the classes of org.lucee.extension.resource.s3.model, so the
 * rest of the extension does not depend on the SDK.
 */
public class AmazonS3Client {

	private static Map<String, AmazonS3Client> pool = new ConcurrentHashMap<String, AmazonS3Client>();

	/*
	 * LDEV-7004: inner clients that are no longer used for new operations (the wrapper expired, or the inner client was
	 * replaced by invalidateAmazonS3). Other threads can still be in the middle of an operation with them, or still read
	 * a response stream that holds one of their pooled connections, so they are not shut down right away but by
	 * shutdownRetired() once their connection pool is idle.
	 */
	private static final ConcurrentLinkedQueue<Retired> retired = new ConcurrentLinkedQueue<Retired>();
	// a retired client is never shut down before this; covers a thread that got the client but has not leased a connection yet
	static final long RETIRED_MIN_AGE = 10_000L;
	// if the state of the connection pool cannot be read, shut down after this
	static final long RETIRED_UNKNOWN_STATE_AGE = 300_000L;
	// shut down after this in any case, even when a connection is still leased (a response stream that is never closed)
	static final long RETIRED_MAX_AGE = 3_600_000L;
	private static final long SHUTDOWN_RETIRED_INTERVAL = 1_000L;
	private static volatile long lastShutdownRetired;
	// LDEV-7004: the state of the connection pool could not be read by reflection, logged once
	private static volatile boolean poolStatsFallbackLogged;

	private static final long DEFAULT_PRESIGN_EXPIRATION = 15 * 60 * 1000L;
	private static final String US_EAST_1 = "us-east-1";

	private org.lucee.extension.resource.s3.region.RegionFactory.Region region;

	// LDEV-7004: volatile and only replaced under the lock of this instance (see invalidateAmazonS3)
	private volatile Inner client;
	// LDEV-7004: true once this wrapper was removed from the pool, an inner client it creates after that is retired too
	private volatile boolean removedFromPool;
	private Log log;

	private long created;

	private String accessKeyId;
	private String secretAccessKey;
	private String host;

	private long liveTimeout;

	private Boolean pathStyleAccess;
	private Boolean ssl;
	// LDEV-7142: one provider per client, the SDK caches and refreshes the credentials of the chain
	private volatile AwsCredentialsProvider credentialsProvider;
	private S3HttpPoolSettings httpPool;

	public static AmazonS3Client get(String accessKeyId, String secretAccessKey, String host, org.lucee.extension.resource.s3.region.RegionFactory.Region region, long liveTimeout,
			Boolean pathStyleAccess, Boolean ssl, S3HttpPoolSettings httpPool, Log log) throws S3Exception {

		S3HttpPoolSettings poolSettings = httpPool == null ? S3HttpPoolSettings.fromEnv() : httpPool;
		String key = S3Util.credentialsCacheKey(accessKeyId, secretAccessKey) + ":" + host + ":" + (region == null ? "default-region" : S3.toString(region)) + ":" + pathStyleAccess + ":" + ssl + ":"
				+ poolSettings.toCacheKey();
		AmazonS3Client client = pool.get(key);
		if (client == null || client.isExpired()) {
			synchronized (pool) {
				AmazonS3Client existing = pool.get(key);
				if (existing == null || existing.isExpired()) {
					// LDEV-7004: other threads can still use the expired client, it is shut down once it is idle
					if (existing != null) existing.removeFromPool();
					pool.put(key, client = new AmazonS3Client(accessKeyId, secretAccessKey, host, region, key, liveTimeout, pathStyleAccess, ssl, poolSettings, log));
					if (log != null) log.debug("S3", "create client for  [" + (S3Util.hasExplicitCredentials(accessKeyId, secretAccessKey) ? accessKeyId : "default-chain") + ":...@" + host
							+ "] maxConnections=" + poolSettings.getEffectiveMaxConnections());
				}
				else {
					client = existing;
				}
			}

		}
		shutdownRetired(System.currentTimeMillis(), false);
		return client;
	}

	private AmazonS3Client(String accessKeyId, String secretAccessKey, String host, org.lucee.extension.resource.s3.region.RegionFactory.Region region, String key,
			long liveTimeout, Boolean pathStyleAccess, Boolean ssl, S3HttpPoolSettings httpPool, Log log) throws S3Exception {
		this.accessKeyId = accessKeyId;
		this.secretAccessKey = secretAccessKey;
		this.host = host;
		this.region = region;
		this.pathStyleAccess = pathStyleAccess;
		this.ssl = ssl;
		this.httpPool = httpPool;
		this.log = log;
		this.created = System.currentTimeMillis();
		client = create();
		this.liveTimeout = liveTimeout;
	}

	/**
	 * the SDK client and the HTTP client it uses, they are created, retired and closed together
	 */
	public static final class Inner {
		final S3Client s3;
		final SdkHttpClient http;

		private Inner(S3Client s3, SdkHttpClient http) {
			this.s3 = s3;
			this.http = http;
		}

		/** same as close(), the name the tests of LDEV-7004 use */
		public void shutdown() {
			close();
		}

		/** used by the tests of LDEV-7004 to see if the client is shut down (a request fails with "Connection pool shut down") */
		public ObjectMetadata getObjectMetadata(String bucketName, String key) {
			software.amazon.awssdk.services.s3.model.HeadObjectResponse r = s3
					.headObject(software.amazon.awssdk.services.s3.model.HeadObjectRequest.builder().bucket(bucketName).key(key).build());
			return ObjectMetadata.fromHeaders(r.sdkHttpResponse().headers());
		}

		void close() {
			try {
				s3.close();
			}
			finally {
				// passed to the builder, so the SDK client does not close it
				http.close();
			}
		}
	}

	Inner create() throws S3Exception {
		SdkHttpClient http = httpPool.apply(ApacheHttpClient.builder()).build();
		try {
			S3ClientBuilder builder = S3Client.builder();
			builder.httpClient(http);
			builder.credentialsProvider(credentialsProvider());
			// like SDK v1: checksums only where the operation requires one; the SDK v2 default (CRC32 for every upload,
			// sent as trailer) is not supported by every S3 compatible service and costs CPU on every request
			builder.requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED);
			builder.responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED);
			// like SDK v1: Content-MD5 for the operations that require a checksum (DeleteObjects, ...),
			// S3 compatible services (MinIO, ...) reject these requests with only a CRC32 checksum
			builder.addPlugin(software.amazon.awssdk.services.s3.LegacyMd5Plugin.create());

			if (isCustomHost()) {
				String signingRegion = region == null ? US_EAST_1 : S3.toString(region);
				builder.endpointOverride(customEndpoint());
				builder.region(software.amazon.awssdk.regions.Region.of(signingRegion));
				if (log != null) log.debug("S3", "custom endpoint [" + host + "] signingRegion [" + signingRegion + "]");
			}
			else {
				if (region != null) {
					builder.region(software.amazon.awssdk.regions.Region.of(region.getName()));
				}
				else {
					// the first region to try your request against, if a bucket is in a different region, try again in the
					// correct region
					builder.region(software.amazon.awssdk.regions.Region.US_EAST_1);
					builder.crossRegionAccessEnabled(true);
				}
				if (Boolean.FALSE.equals(ssl)) {
					builder.endpointOverride(URI.create("http://" + awsEndpointHost()));
				}
			}
			if (Boolean.FALSE.equals(ssl) && log != null) log.debug("S3", "ssl=false: using plain HTTP for endpoint [" + host + "]");

			boolean pathStyle = isPathStyle();
			if (log != null) {
				if (pathStyleAccess != null) log.debug("S3", "pathStyleAccess=" + pathStyleAccess + " (explicit)");
				else if (pathStyle) log.debug("S3", "pathStyleAccess=true (auto-detected: unrecognised host [" + host + "])");
			}
			builder.serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(pathStyle).build());

			builder.overrideConfiguration(ClientOverrideConfiguration.builder()
					.addExecutionInterceptor(new S3HttpPoolMonitor(httpPool, log, (S3Util.hasExplicitCredentials(accessKeyId, secretAccessKey) ? accessKeyId : "default-chain") + ":...@" + host))
					.build());
			return new Inner(builder.build(), http);
		}
		catch (RuntimeException e) {
			http.close();
			throw e;
		}
	}

	private boolean isCustomHost() {
		return host != null && !host.isEmpty() && !host.equalsIgnoreCase(S3.DEFAULT_HOST);
	}

	/**
	 * custom endpoint (MinIO, Ceph, ... or another provider), path style unless defined otherwise
	 */
	private boolean isPathStyle() {
		if (pathStyleAccess != null) return pathStyleAccess.booleanValue();
		// custom endpoint that is not a recognised cloud provider (e.g. MinIO, Ceph, local S3-compatible store)
		// → path-style, the SDK uses host/bucket instead of bucket.host
		return isCustomHost() && !isKnownCloudProvider(host);
	}

	private URI customEndpoint() {
		if (host.indexOf("://") != -1) return URI.create(host);
		return URI.create((Boolean.FALSE.equals(ssl) ? "http" : "https") + "://" + host);
	}

	private String awsEndpointHost() {
		String name = region == null ? US_EAST_1 : region.getName();
		if (US_EAST_1.equals(name)) return S3.DEFAULT_HOST;
		return "s3." + name + ".amazonaws.com";
	}

	private AwsCredentialsProvider credentialsProvider() {
		AwsCredentialsProvider p = credentialsProvider;
		if (p == null) {
			if (S3Util.hasExplicitCredentials(accessKeyId, secretAccessKey)) {
				p = StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKeyId, secretAccessKey));
			}
			else {
				// LDEV-7042: EC2 instance role, ECS task role, env vars, system properties, ~/.aws profile
				p = new DefaultChainCredentialsProvider();
			}
			credentialsProvider = p;
		}
		return p;
	}

	/**
	 * LDEV-7142: the credentials the client signs with (explicit keys or the default chain). Call it for every use and
	 * do not keep the result: the SDK refreshes temporary credentials (instance or task role) before they expire.
	 */
	public AWSCredentials getCredentials() {
		final AwsCredentials c;
		try {
			c = credentialsProvider().resolveCredentials();
		}
		catch (RuntimeException e) {
			throw convert(e);
		}
		if (c instanceof AwsSessionCredentials) {
			final AwsSessionCredentials sc = (AwsSessionCredentials) c;
			return new AWSSessionCredentials() {
				@Override
				public String getAWSAccessKeyId() {
					return sc.accessKeyId();
				}

				@Override
				public String getAWSSecretKey() {
					return sc.secretAccessKey();
				}

				@Override
				public String getSessionToken() {
					return sc.sessionToken();
				}
			};
		}
		return new AWSCredentials() {
			@Override
			public String getAWSAccessKeyId() {
				return c.accessKeyId();
			}

			@Override
			public String getAWSSecretKey() {
				return c.secretAccessKey();
			}
		};
	}

	/**
	 * Wraps the {@link DefaultCredentialsProvider} so a missing chain produces a clear error. The AWS SDK caches and
	 * refreshes the credentials; this wrapper is built once per client (LDEV-7042).
	 */
	private static final class DefaultChainCredentialsProvider implements AwsCredentialsProvider {
		private final DefaultCredentialsProvider chain = DefaultCredentialsProvider.builder().build();

		@Override
		public AwsCredentials resolveCredentials() {
			AwsCredentials v1Props = legacySystemProperties();
			if (v1Props != null) return v1Props;
			try {
				return chain.resolveCredentials();
			}
			catch (software.amazon.awssdk.core.exception.SdkClientException e) {
				throw software.amazon.awssdk.core.exception.SdkClientException.builder()
						.message("No S3 credentials found. "
								+ "Set accessKeyId and secretAccessKey (function arguments, Application.cfc, LUCEE_S3_ACCESSKEYID / LUCEE_S3_SECRETACCESSKEY, or the s3:// URL), "
								+ "or provide credentials through the AWS default credentials provider chain "
								+ "(AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY, Java system properties aws.accessKeyId / aws.secretAccessKey, "
								+ "the ~/.aws credentials profile, an ECS task role, or an EC2 instance role).")
						.cause(e).build();
			}
		}
	}

	/**
	 * SDK v1 read the secret key from the system property aws.secretKey, SDK v2 reads aws.secretAccessKey. Keep the v1 name
	 * working, in the same order as the v1 chain: environment variables first, then the system properties.
	 */
	private static AwsCredentials legacySystemProperties() {
		if (!isEmpty(System.getenv("AWS_ACCESS_KEY_ID")) || !isEmpty(System.getenv("AWS_SECRET_ACCESS_KEY"))) return null;
		String accessKey = System.getProperty("aws.accessKeyId");
		String secretKey = System.getProperty("aws.secretKey");
		if (isEmpty(accessKey) || isEmpty(secretKey)) return null;
		String token = System.getProperty("aws.sessionToken");
		if (!isEmpty(token)) return AwsSessionCredentials.create(accessKey.trim(), secretKey.trim(), token.trim());
		return AwsBasicCredentials.create(accessKey.trim(), secretKey.trim());
	}

	private static boolean isKnownCloudProvider(String host) {
		String hostLC = host.toLowerCase();
		for (String provider: S3.PROVIDERS) {
			if (hostLC.endsWith(provider)) return true;
		}
		return false;
	}

	public boolean isBackBlaze() {
		return host != null && host.toLowerCase().indexOf(S3.BACKBLAZE.toLowerCase()) != -1;
	}

	public boolean isWasabi() {
		return host != null && host.toLowerCase().indexOf(S3.WASABI.toLowerCase()) != -1;
	}

	public boolean isGoogle() {
		return host != null && host.toLowerCase().indexOf(S3.GOOGLE.toLowerCase()) != -1;
	}

	private boolean isExpired() {
		return liveTimeout > 0 && (System.currentTimeMillis() - created) > liveTimeout;
	}

	/////////////////////////////////// execution ///////////////////////////////////

	private interface Op<T> {
		T run(Inner c);
	}

	/**
	 * runs the operation with the current inner client; if the connection pool of that client turns out to be shut down
	 * (LDEV-7004), once more with a new one. Exceptions of the SDK are translated into the model exceptions.
	 */
	private <T> T exec(Op<T> op) {
		Inner c = client;
		try {
			return op.run(c);
		}
		catch (RuntimeException e) {
			Inner fresh;
			try {
				fresh = retry(c, e);
			}
			catch (RuntimeException re) {
				throw convert(re);
			}
			try {
				return op.run(fresh);
			}
			catch (RuntimeException e2) {
				throw convert(e2);
			}
		}
	}

	/**
	 * the request timeout of the current call (argument requestTimeout of the functions): the limit of one HTTP attempt
	 * and of the whole request including the retries
	 */
	private static AwsRequestOverrideConfiguration ovr() {
		return ovr(null);
	}

	private static AwsRequestOverrideConfiguration ovr(Map<String, String> headers) {
		Long timeout = S3Util.getRequestTimeout();
		if (timeout == null && (headers == null || headers.isEmpty())) return null;
		AwsRequestOverrideConfiguration.Builder b = AwsRequestOverrideConfiguration.builder();
		if (timeout != null) {
			Duration d = Duration.ofMillis(timeout.longValue());
			b.apiCallTimeout(d).apiCallAttemptTimeout(d);
		}
		if (headers != null) {
			for (Map.Entry<String, String> e: headers.entrySet()) {
				b.putHeader(e.getKey(), e.getValue());
			}
		}
		return b.build();
	}

	/**
	 * translates an exception of the SDK into the model exceptions, an error response of the service is parsed the same
	 * way SDK v1 did (error code, message, request ids and the additional details of the error document)
	 */
	static RuntimeException convert(RuntimeException e) {
		if (e instanceof AmazonClientException) return e;
		if (e instanceof AwsServiceException) return toAmazonS3Exception((AwsServiceException) e);
		if (e instanceof SdkException) return new org.lucee.extension.resource.s3.model.SdkClientException(e.getMessage(), e);
		return e;
	}

	static AmazonS3Exception toAmazonS3Exception(AwsServiceException se) {
		AwsErrorDetails details = se.awsErrorDetails();
		SdkHttpResponse rsp = details == null ? null : details.sdkHttpResponse();
		int status = se.statusCode();
		String raw = null;
		try {
			if (details != null && details.rawResponse() != null) raw = details.rawResponse().asUtf8String();
		}
		catch (Exception ignore) {
		}
		if (raw != null && raw.trim().isEmpty()) raw = null;

		Map<String, String> additional = new LinkedHashMap<String, String>();
		String bucketRegion = rsp == null ? null : rsp.firstMatchingHeader(Headers.S3_BUCKET_REGION).orElse(null);

		Element error = raw == null ? null : parseError(raw);
		AmazonS3Exception ex;
		if (error != null) {
			addDetail(additional, Headers.S3_BUCKET_REGION, bucketRegion);
			String code = null, message = null, requestId = null, hostId = null;
			NodeList children = error.getChildNodes();
			for (int i = 0; i < children.getLength(); i++) {
				Node n = children.item(i);
				if (!(n instanceof Element)) continue;
				String name = n.getLocalName() == null ? n.getNodeName() : n.getLocalName();
				String text = n.getTextContent() == null ? null : n.getTextContent().trim();
				if ("Message".equals(name)) message = text;
				else if ("Code".equals(name)) code = text;
				else if ("RequestId".equals(name)) requestId = text;
				else if ("HostId".equals(name)) hostId = text;
				else addDetail(additional, name, text);
			}
			ex = new AmazonS3Exception(message, se);
			ex.setErrorCode(code);
			ex.setRequestId(requestId);
			ex.setExtendedRequestId(hostId);
		}
		else if (details != null && !isEmpty(details.errorCode()) && !Boolean.TRUE.equals(S3HttpPoolMonitor.isHeadFailure(se))) {
			// the SDK parsed the error document, but the raw body was not kept (for example CopyObject)
			addDetail(additional, Headers.S3_BUCKET_REGION, bucketRegion);
			ex = new AmazonS3Exception(details.errorMessage(), se);
			ex.setErrorCode(details.errorCode());
			ex.setRequestId(se.requestId());
			if (se instanceof software.amazon.awssdk.services.s3.model.S3Exception) {
				ex.setExtendedRequestId(((software.amazon.awssdk.services.s3.model.S3Exception) se).extendedRequestId());
			}
		}
		else {
			// no error document (HEAD) or one that cannot be parsed: what the status line and the headers tell
			String statusText = rsp == null ? null : rsp.statusText().orElse(null);
			if (statusText == null) statusText = reasonPhrase(status);
			ex = new AmazonS3Exception(statusText, se);
			ex.setErrorCode(status + " " + statusText);
			if (rsp != null) {
				ex.setRequestId(rsp.firstMatchingHeader(Headers.REQUEST_ID).orElse(null));
				ex.setExtendedRequestId(rsp.firstMatchingHeader(Headers.EXTENDED_REQUEST_ID).orElse(null));
			}
			addDetail(additional, Headers.S3_BUCKET_REGION, bucketRegion);
		}
		ex.setHeadRequest(Boolean.TRUE.equals(S3HttpPoolMonitor.isHeadFailure(se)));
		if (rsp != null) ex.setCloudFrontId(rsp.firstMatchingHeader(Headers.CLOUD_FRONT_ID).orElse(null));
		ex.setErrorResponseXml(raw);
		ex.setStatusCode(status);
		ex.setAdditionalDetails(additional.isEmpty() ? null : additional);
		return ex;
	}

	private static boolean isEmpty(String str) {
		return str == null || str.trim().isEmpty();
	}

	private static void addDetail(Map<String, String> map, String key, String value) {
		if (value == null || value.trim().isEmpty()) return;
		String existing = map.get(key);
		map.put(key, existing == null ? value : existing + "\n" + value);
	}

	private static Element parseError(String raw) {
		try {
			DocumentBuilderFactory f = DocumentBuilderFactory.newInstance();
			f.setNamespaceAware(true);
			// not every parser supports this feature (the one found in the Lucee environment may differ)
			try {
				f.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
			}
			catch (Exception ignore) {
			}
			f.setExpandEntityReferences(false);
			DocumentBuilder b = f.newDocumentBuilder();
			Document doc = b.parse(new InputSource(new StringReader(raw)));
			Element root = doc.getDocumentElement();
			String name = root.getLocalName() == null ? root.getNodeName() : root.getLocalName();
			if (!"Error".equals(name)) return null;
			// like SDK v1: an error element with nested elements is not supported
			NodeList children = root.getChildNodes();
			for (int i = 0; i < children.getLength(); i++) {
				Node n = children.item(i);
				if (!(n instanceof Element)) continue;
				NodeList cc = n.getChildNodes();
				for (int j = 0; j < cc.getLength(); j++) {
					if (cc.item(j) instanceof Element) return null;
				}
			}
			return root;
		}
		catch (Exception e) {
			return null;
		}
	}

	private static String reasonPhrase(int status) {
		switch (status) {
		case 301:
			return "Moved Permanently";
		case 304:
			return "Not Modified";
		case 307:
			return "Temporary Redirect";
		case 400:
			return "Bad Request";
		case 403:
			return "Forbidden";
		case 404:
			return "Not Found";
		case 405:
			return "Method Not Allowed";
		case 409:
			return "Conflict";
		case 412:
			return "Precondition Failed";
		case 416:
			return "Requested Range Not Satisfiable";
		case 500:
			return "Internal Server Error";
		case 501:
			return "Not Implemented";
		case 503:
			return "Service Unavailable";
		default:
			return "";
		}
	}

	/////////////////////////////////// conversion ///////////////////////////////////

	private static Date toDate(Instant i) {
		return i == null ? null : Date.from(i);
	}

	private static Owner toOwner(software.amazon.awssdk.services.s3.model.Owner o) {
		if (o == null) return null;
		return new Owner(o.id(), o.displayName());
	}

	private static Owner toOwner(software.amazon.awssdk.services.s3.model.Initiator o) {
		if (o == null) return null;
		return new Owner(o.id(), o.displayName());
	}

	private static String q(String etag) {
		return ObjectMetadata.removeQuotes(etag);
	}

	private static AccessControlList toACL(software.amazon.awssdk.services.s3.model.Owner owner, List<software.amazon.awssdk.services.s3.model.Grant> grants) {
		AccessControlList acl = new AccessControlList();
		acl.setOwner(toOwner(owner));
		if (grants != null) {
			for (software.amazon.awssdk.services.s3.model.Grant g: grants) {
				software.amazon.awssdk.services.s3.model.Grantee ge = g.grantee();
				Grantee grantee = null;
				if (ge != null) {
					software.amazon.awssdk.services.s3.model.Type t = ge.type();
					if (t == software.amazon.awssdk.services.s3.model.Type.GROUP) {
						grantee = GroupGrantee.parseGroupGrantee(ge.uri());
						if (grantee == null) grantee = new CanonicalGrantee(ge.uri());
					}
					else if (t == software.amazon.awssdk.services.s3.model.Type.AMAZON_CUSTOMER_BY_EMAIL) {
						grantee = new EmailAddressGrantee(ge.emailAddress());
					}
					else {
						CanonicalGrantee cg = new CanonicalGrantee(ge.id());
						cg.setDisplayName(ge.displayName());
						grantee = cg;
					}
				}
				acl.getGrantsAsList().add(new Grant(grantee, Permission.parsePermission(g.permissionAsString())));
			}
		}
		return acl;
	}

	private static software.amazon.awssdk.services.s3.model.AccessControlPolicy toPolicy(AccessControlList acl) {
		software.amazon.awssdk.services.s3.model.AccessControlPolicy.Builder b = software.amazon.awssdk.services.s3.model.AccessControlPolicy.builder();
		Owner o = acl.getOwner();
		if (o != null) b.owner(software.amazon.awssdk.services.s3.model.Owner.builder().id(o.getId()).displayName(o.getDisplayName()).build());
		List<software.amazon.awssdk.services.s3.model.Grant> grants = new ArrayList<software.amazon.awssdk.services.s3.model.Grant>();
		for (Grant g: acl.getGrantsAsList()) {
			Grantee ge = g.getGrantee();
			software.amazon.awssdk.services.s3.model.Grantee.Builder gb = software.amazon.awssdk.services.s3.model.Grantee.builder();
			if (ge instanceof GroupGrantee) gb.type(software.amazon.awssdk.services.s3.model.Type.GROUP).uri(ge.getIdentifier());
			else if (ge instanceof EmailAddressGrantee) gb.type(software.amazon.awssdk.services.s3.model.Type.AMAZON_CUSTOMER_BY_EMAIL).emailAddress(ge.getIdentifier());
			else {
				gb.type(software.amazon.awssdk.services.s3.model.Type.CANONICAL_USER).id(ge.getIdentifier());
				if (ge instanceof CanonicalGrantee && ((CanonicalGrantee) ge).getDisplayName() != null) gb.displayName(((CanonicalGrantee) ge).getDisplayName());
			}
			grants.add(software.amazon.awssdk.services.s3.model.Grant.builder().grantee(gb.build()).permission(g.getPermission() == null ? null : g.getPermission().toString()).build());
		}
		b.grants(grants);
		return b.build();
	}

	/**
	 * the x-amz-grant-* headers SDK v1 sent for an access control list on a put, copy or create bucket, per permission
	 */
	private static Map<Permission, String> toGrantHeaders(AccessControlList acl) {
		Map<Permission, String> map = new LinkedHashMap<Permission, String>();
		for (Grant g: acl.getGrantsAsList()) {
			if (g.getGrantee() == null || g.getPermission() == null) continue;
			String v = g.getGrantee().getTypeIdentifier() + "=\"" + g.getGrantee().getIdentifier() + "\"";
			String existing = map.get(g.getPermission());
			map.put(g.getPermission(), existing == null ? v : existing + ", " + v);
		}
		return map;
	}

	/**
	 * the values of an ObjectMetadata that are sent with a put, copy (with new metadata) or create multipart upload
	 */
	private static final class Meta {
		String contentType;
		String cacheControl;
		String contentDisposition;
		String contentEncoding;
		String contentLanguage;
		String contentMd5;
		Instant expires;
		Map<String, String> user;
		String sse;
		String kmsKeyId;
		String redirect;
		String storageClass;

		Meta(ObjectMetadata md) {
			if (md == null) return;
			contentType = md.getContentType();
			cacheControl = md.getCacheControl();
			contentDisposition = md.getContentDisposition();
			contentEncoding = md.getContentEncoding();
			contentLanguage = md.getContentLanguage();
			contentMd5 = md.getContentMD5();
			if (md.getHttpExpiresDate() != null) expires = md.getHttpExpiresDate().toInstant();
			if (md.getUserMetadata() != null && !md.getUserMetadata().isEmpty()) user = new LinkedHashMap<String, String>(md.getUserMetadata());
			sse = md.getSSEAlgorithm();
			Object kms = md.getRawMetadataValue(Headers.SERVER_SIDE_ENCRYPTION_AWS_KMS_KEYID);
			if (kms != null) kmsKeyId = kms.toString();
			Object r = md.getRawMetadataValue(Headers.REDIRECT_LOCATION);
			if (r != null) redirect = r.toString();
			storageClass = md.getStorageClass();
		}
	}

	/////////////////////////////////// operations ///////////////////////////////////

	public List<Bucket> listBuckets() {
		return exec(c -> {
			List<Bucket> list = new ArrayList<Bucket>();
			String token = null;
			do {
				software.amazon.awssdk.services.s3.model.ListBucketsRequest.Builder b = software.amazon.awssdk.services.s3.model.ListBucketsRequest.builder().overrideConfiguration(ovr());
				if (token != null) b.continuationToken(token);
				software.amazon.awssdk.services.s3.model.ListBucketsResponse r = c.s3.listBuckets(b.build());
				Owner owner = toOwner(r.owner());
				for (software.amazon.awssdk.services.s3.model.Bucket vb: r.buckets()) {
					Bucket bucket = new Bucket(vb.name());
					bucket.setOwner(owner);
					bucket.setCreationDate(toDate(vb.creationDate()));
					list.add(bucket);
				}
				token = r.continuationToken();
			}
			while (token != null && !token.isEmpty());
			return list;
		});
	}

	public Owner getS3AccountOwner() {
		return exec(c -> toOwner(c.s3.listBuckets(software.amazon.awssdk.services.s3.model.ListBucketsRequest.builder().overrideConfiguration(ovr()).build()).owner()));
	}

	public Bucket createBucket(String bucketName) {
		return createBucket(new CreateBucketRequest(bucketName));
	}

	public Bucket createBucket(CreateBucketRequest req) {
		final String name = req.getBucketName();
		String r = req.getRegion();
		if (r == null || r.isEmpty()) r = region == null ? null : region.getName();
		final String location = r;
		return exec(c -> {
			software.amazon.awssdk.services.s3.model.CreateBucketRequest.Builder b = software.amazon.awssdk.services.s3.model.CreateBucketRequest.builder().bucket(name).overrideConfiguration(ovr());
			// only set the location constraint if the region is not us-east-1 (like SDK v1)
			if (location != null && !location.isEmpty() && !US_EAST_1.equalsIgnoreCase(location) && !"US".equals(location)) {
				b.createBucketConfiguration(software.amazon.awssdk.services.s3.model.CreateBucketConfiguration.builder().locationConstraint(location).build());
			}
			if (req.getCannedAcl() != null) b.acl(req.getCannedAcl().toString());
			else if (req.getAccessControlList() != null) {
				for (Map.Entry<Permission, String> e: toGrantHeaders(req.getAccessControlList()).entrySet()) {
					switch (e.getKey()) {
					case FullControl:
						b.grantFullControl(e.getValue());
						break;
					case Read:
						b.grantRead(e.getValue());
						break;
					case Write:
						b.grantWrite(e.getValue());
						break;
					case ReadAcp:
						b.grantReadACP(e.getValue());
						break;
					case WriteAcp:
						b.grantWriteACP(e.getValue());
						break;
					}
				}
			}
			c.s3.createBucket(b.build());
			return new Bucket(name);
		});
	}

	public void deleteBucket(String bucketName) {
		exec(c -> c.s3.deleteBucket(software.amazon.awssdk.services.s3.model.DeleteBucketRequest.builder().bucket(bucketName).overrideConfiguration(ovr()).build()));
	}

	/**
	 * like SDK v1: a bucket exists if it is readable (its ACL), the access is denied or the bucket is in another region
	 */
	public boolean doesBucketExistV2(String bucketName) {
		try {
			getBucketAcl(bucketName);
			return true;
		}
		catch (AmazonServiceException ase) {
			if (ase.getStatusCode() == 301 || ase.getStatusCode() == 403) return true;
			if (ase.getStatusCode() == 404) return false;
			throw ase;
		}
	}

	/**
	 * the region of the bucket, "US" for us-east-1 (as SDK v1 returned it)
	 */
	public String getBucketLocation(String bucketName) {
		return exec(c -> {
			String loc = c.s3.getBucketLocation(software.amazon.awssdk.services.s3.model.GetBucketLocationRequest.builder().bucket(bucketName).overrideConfiguration(ovr()).build()).locationConstraintAsString();
			if (loc == null || loc.isEmpty() || "null".equals(loc)) return "US";
			// the legacy name of eu-west-1
			if ("EU".equals(loc)) return "eu-west-1";
			return loc;
		});
	}

	public AccessControlList getBucketAcl(String bucketName) {
		return exec(c -> {
			software.amazon.awssdk.services.s3.model.GetBucketAclResponse r = c.s3.getBucketAcl(software.amazon.awssdk.services.s3.model.GetBucketAclRequest.builder().bucket(bucketName).overrideConfiguration(ovr()).build());
			return toACL(r.owner(), r.grants());
		});
	}

	public void setBucketAcl(String bucketName, AccessControlList acl) {
		exec(c -> c.s3.putBucketAcl(software.amazon.awssdk.services.s3.model.PutBucketAclRequest.builder().bucket(bucketName).accessControlPolicy(toPolicy(acl)).overrideConfiguration(ovr()).build()));
	}

	public void setBucketAcl(String bucketName, CannedAccessControlList acl) {
		exec(c -> c.s3.putBucketAcl(software.amazon.awssdk.services.s3.model.PutBucketAclRequest.builder().bucket(bucketName).acl(acl.toString()).overrideConfiguration(ovr()).build()));
	}

	public AccessControlList getObjectAcl(String bucketName, String key) {
		return getObjectAcl(bucketName, key, null);
	}

	public AccessControlList getObjectAcl(String bucketName, String key, String versionId) {
		return exec(c -> {
			software.amazon.awssdk.services.s3.model.GetObjectAclResponse r = c.s3.getObjectAcl(software.amazon.awssdk.services.s3.model.GetObjectAclRequest.builder().bucket(bucketName).key(key).versionId(versionId).overrideConfiguration(ovr()).build());
			return toACL(r.owner(), r.grants());
		});
	}

	public void setObjectAcl(String bucketName, String key, AccessControlList acl) {
		exec(c -> c.s3.putObjectAcl(software.amazon.awssdk.services.s3.model.PutObjectAclRequest.builder().bucket(bucketName).key(key).accessControlPolicy(toPolicy(acl)).overrideConfiguration(ovr()).build()));
	}

	public void setObjectAcl(String bucketName, String key, CannedAccessControlList acl) {
		exec(c -> c.s3.putObjectAcl(software.amazon.awssdk.services.s3.model.PutObjectAclRequest.builder().bucket(bucketName).key(key).acl(acl.toString()).overrideConfiguration(ovr()).build()));
	}

	public ObjectListing listObjects(String bucketName) {
		return listObjects(new ListObjectsRequest(bucketName, null, null, null, null));
	}

	public ObjectListing listObjects(String bucketName, String prefix) {
		return listObjects(new ListObjectsRequest(bucketName, prefix, null, null, null));
	}

	public ObjectListing listObjects(ListObjectsRequest req) {
		return exec(c -> {
			software.amazon.awssdk.services.s3.model.ListObjectsRequest.Builder b = software.amazon.awssdk.services.s3.model.ListObjectsRequest.builder().bucket(req.getBucketName()).overrideConfiguration(ovr());
			if (req.getPrefix() != null) b.prefix(req.getPrefix());
			if (req.getMarker() != null) b.marker(req.getMarker());
			if (req.getDelimiter() != null) b.delimiter(req.getDelimiter());
			if (req.getMaxKeys() != null) b.maxKeys(req.getMaxKeys());
			if (req.getEncodingType() != null) b.encodingType(req.getEncodingType());
			software.amazon.awssdk.services.s3.model.ListObjectsResponse r = c.s3.listObjects(b.build());

			ObjectListing l = new ObjectListing();
			l.setBucketName(req.getBucketName());
			l.setPrefix(req.getPrefix());
			l.setMarker(req.getMarker());
			l.setDelimiter(req.getDelimiter());
			l.setEncodingType(req.getEncodingType());
			if (r.maxKeys() != null) l.setMaxKeys(r.maxKeys().intValue());
			else if (req.getMaxKeys() != null) l.setMaxKeys(req.getMaxKeys().intValue());
			l.setTruncated(Boolean.TRUE.equals(r.isTruncated()));
			for (software.amazon.awssdk.services.s3.model.S3Object o: r.contents()) {
				S3ObjectSummary s = new S3ObjectSummary();
				s.setBucketName(req.getBucketName());
				s.setKey(o.key());
				s.setETag(q(o.eTag()));
				s.setSize(o.size() == null ? 0 : o.size().longValue());
				s.setLastModified(toDate(o.lastModified()));
				s.setStorageClass(o.storageClassAsString());
				s.setOwner(toOwner(o.owner()));
				l.getObjectSummaries().add(s);
			}
			for (software.amazon.awssdk.services.s3.model.CommonPrefix cp: r.commonPrefixes()) {
				l.getCommonPrefixes().add(cp.prefix());
			}
			String next = r.nextMarker();
			// S3 only returns NextMarker when a delimiter is used, otherwise the last key is the marker (like SDK v1)
			if (l.isTruncated() && (next == null || next.isEmpty())) {
				next = null;
				if (!l.getObjectSummaries().isEmpty()) next = l.getObjectSummaries().get(l.getObjectSummaries().size() - 1).getKey();
				else if (!l.getCommonPrefixes().isEmpty()) next = l.getCommonPrefixes().get(l.getCommonPrefixes().size() - 1);
			}
			l.setNextMarker(next);
			return l;
		});
	}

	public ObjectListing listNextBatchOfObjects(ObjectListing previous) {
		if (!previous.isTruncated()) {
			ObjectListing empty = new ObjectListing();
			empty.setBucketName(previous.getBucketName());
			empty.setDelimiter(previous.getDelimiter());
			empty.setMarker(previous.getNextMarker());
			empty.setMaxKeys(previous.getMaxKeys());
			empty.setPrefix(previous.getPrefix());
			empty.setEncodingType(previous.getEncodingType());
			empty.setTruncated(false);
			return empty;
		}
		ListObjectsRequest req = new ListObjectsRequest(previous.getBucketName(), previous.getPrefix(), previous.getNextMarker(), previous.getDelimiter(),
				previous.getMaxKeys() > 0 ? Integer.valueOf(previous.getMaxKeys()) : null);
		req.setEncodingType(previous.getEncodingType());
		return listObjects(req);
	}

	public VersionListing listVersions(String bucketName, String prefix) {
		return listVersions(new ListVersionsRequest(bucketName).withPrefix(prefix));
	}

	public VersionListing listVersions(ListVersionsRequest req) {
		return exec(c -> {
			software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest.Builder b = software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest.builder().bucket(req.getBucketName()).overrideConfiguration(ovr());
			if (req.getPrefix() != null) b.prefix(req.getPrefix());
			if (req.getKeyMarker() != null) b.keyMarker(req.getKeyMarker());
			if (req.getVersionIdMarker() != null) b.versionIdMarker(req.getVersionIdMarker());
			if (req.getDelimiter() != null) b.delimiter(req.getDelimiter());
			if (req.getMaxResults() != null) b.maxKeys(req.getMaxResults());
			if (req.getEncodingType() != null) b.encodingType(req.getEncodingType());
			software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse r = c.s3.listObjectVersions(b.build());

			VersionListing l = new VersionListing();
			l.setBucketName(req.getBucketName());
			l.setPrefix(req.getPrefix());
			l.setKeyMarker(req.getKeyMarker());
			l.setVersionIdMarker(req.getVersionIdMarker());
			l.setDelimiter(req.getDelimiter());
			l.setEncodingType(req.getEncodingType());
			if (r.maxKeys() != null) l.setMaxKeys(r.maxKeys().intValue());
			l.setTruncated(Boolean.TRUE.equals(r.isTruncated()));
			l.setNextKeyMarker(r.nextKeyMarker());
			l.setNextVersionIdMarker(r.nextVersionIdMarker());
			List<S3VersionSummary> all = new ArrayList<S3VersionSummary>();
			for (software.amazon.awssdk.services.s3.model.ObjectVersion v: r.versions()) {
				S3VersionSummary s = new S3VersionSummary();
				s.setBucketName(req.getBucketName());
				s.setKey(v.key());
				s.setVersionId(v.versionId());
				s.setIsLatest(Boolean.TRUE.equals(v.isLatest()));
				s.setLastModified(toDate(v.lastModified()));
				s.setOwner(toOwner(v.owner()));
				s.setSize(v.size() == null ? 0 : v.size().longValue());
				s.setETag(q(v.eTag()));
				s.setStorageClass(v.storageClassAsString());
				all.add(s);
			}
			for (software.amazon.awssdk.services.s3.model.DeleteMarkerEntry d: r.deleteMarkers()) {
				S3VersionSummary s = new S3VersionSummary();
				s.setBucketName(req.getBucketName());
				s.setKey(d.key());
				s.setVersionId(d.versionId());
				s.setIsLatest(Boolean.TRUE.equals(d.isLatest()));
				s.setLastModified(toDate(d.lastModified()));
				s.setOwner(toOwner(d.owner()));
				s.setIsDeleteMarker(true);
				all.add(s);
			}
			// S3 sends versions and delete markers in one list ordered by key, newest first; SDK v2 splits them
			if (!r.deleteMarkers().isEmpty()) {
				Collections.sort(all, new Comparator<S3VersionSummary>() {
					@Override
					public int compare(S3VersionSummary a, S3VersionSummary b) {
						int c = a.getKey().compareTo(b.getKey());
						if (c != 0) return c;
						if (a.isLatest() != b.isLatest()) return a.isLatest() ? -1 : 1;
						Date da = a.getLastModified(), db = b.getLastModified();
						if (da == null || db == null) return 0;
						return db.compareTo(da);
					}
				});
			}
			l.setVersionSummaries(all);
			for (software.amazon.awssdk.services.s3.model.CommonPrefix cp: r.commonPrefixes()) {
				l.getCommonPrefixes().add(cp.prefix());
			}
			return l;
		});
	}

	public VersionListing listNextBatchOfVersions(VersionListing previous) {
		if (!previous.isTruncated()) {
			VersionListing empty = new VersionListing();
			empty.setBucketName(previous.getBucketName());
			empty.setDelimiter(previous.getDelimiter());
			empty.setKeyMarker(previous.getNextKeyMarker());
			empty.setVersionIdMarker(previous.getNextVersionIdMarker());
			empty.setMaxKeys(previous.getMaxKeys());
			empty.setPrefix(previous.getPrefix());
			empty.setEncodingType(previous.getEncodingType());
			empty.setTruncated(false);
			return empty;
		}
		ListVersionsRequest req = new ListVersionsRequest(previous.getBucketName()).withPrefix(previous.getPrefix()).withKeyMarker(previous.getNextKeyMarker())
				.withVersionIdMarker(previous.getNextVersionIdMarker()).withDelimiter(previous.getDelimiter())
				.withMaxResults(previous.getMaxKeys() > 0 ? Integer.valueOf(previous.getMaxKeys()) : null).withEncodingType(previous.getEncodingType());
		return listVersions(req);
	}

	public ObjectMetadata getObjectMetadata(String bucketName, String key) {
		return getObjectMetadata(new GetObjectMetadataRequest(bucketName, key));
	}

	public ObjectMetadata getObjectMetadata(GetObjectMetadataRequest req) {
		return exec(c -> {
			software.amazon.awssdk.services.s3.model.HeadObjectResponse r = c.s3
					.headObject(software.amazon.awssdk.services.s3.model.HeadObjectRequest.builder().bucket(req.getBucketName()).key(req.getKey()).versionId(req.getVersionId()).overrideConfiguration(ovr()).build());
			return ObjectMetadata.fromHeaders(r.sdkHttpResponse().headers());
		});
	}

	public boolean doesObjectExist(String bucketName, String key) {
		try {
			getObjectMetadata(bucketName, key);
			return true;
		}
		catch (AmazonS3Exception e) {
			if (e.getStatusCode() == 404) return false;
			throw e;
		}
	}

	public S3Object getObject(String bucketName, String key) {
		return getObject(new GetObjectRequest(bucketName, key));
	}

	public S3Object getObject(GetObjectRequest req) {
		return exec(c -> {
			software.amazon.awssdk.services.s3.model.GetObjectRequest.Builder b = software.amazon.awssdk.services.s3.model.GetObjectRequest.builder().bucket(req.getBucketName()).key(req.getKey()).versionId(req.getVersionId()).overrideConfiguration(ovr());
			long[] range = req.getRange();
			if (range != null) b.range("bytes=" + range[0] + "-" + (range.length > 1 && range[1] >= 0 ? String.valueOf(range[1]) : ""));
			ResponseInputStream<software.amazon.awssdk.services.s3.model.GetObjectResponse> in = c.s3.getObject(b.build());
			S3Object o = new S3Object();
			o.setBucketName(req.getBucketName());
			o.setKey(req.getKey());
			o.setObjectMetadata(ObjectMetadata.fromHeaders(in.response().sdkHttpResponse().headers()));
			o.setObjectContent(in);
			return o;
		});
	}

	public PutObjectResult putObject(PutObjectRequest req) {
		final ObjectMetadata md = req.getMetadata() == null ? new ObjectMetadata() : req.getMetadata();
		final Meta m = new Meta(md);
		final InputStream input = req.getInputStream();
		try {
			return exec(c -> {
				software.amazon.awssdk.services.s3.model.PutObjectRequest.Builder b = software.amazon.awssdk.services.s3.model.PutObjectRequest.builder().bucket(req.getBucketName()).key(req.getKey());
				if (m.contentType != null) b.contentType(m.contentType);
				if (m.cacheControl != null) b.cacheControl(m.cacheControl);
				if (m.contentDisposition != null) b.contentDisposition(m.contentDisposition);
				if (m.contentEncoding != null) b.contentEncoding(m.contentEncoding);
				if (m.contentLanguage != null) b.contentLanguage(m.contentLanguage);
				if (m.contentMd5 != null) b.contentMD5(m.contentMd5);
				if (m.expires != null) b.expires(m.expires);
				if (m.user != null) b.metadata(m.user);
				if (m.redirect != null) b.websiteRedirectLocation(m.redirect);
				String sc = req.getStorageClass() != null ? req.getStorageClass() : m.storageClass;
				if (sc != null) b.storageClass(sc);
				if (req.getSSEAwsKeyManagementParams() != null) {
					b.serverSideEncryption(req.getSSEAwsKeyManagementParams().getEncryption());
					if (req.getSSEAwsKeyManagementParams().getAwsKmsKeyId() != null) b.ssekmsKeyId(req.getSSEAwsKeyManagementParams().getAwsKmsKeyId());
				}
				else {
					if (m.sse != null) b.serverSideEncryption(m.sse);
					if (m.kmsKeyId != null) b.ssekmsKeyId(m.kmsKeyId);
				}
				Map<String, String> extra = null;
				if (req.getCannedAcl() != null) b.acl(req.getCannedAcl().toString());
				else if (req.getAccessControlList() != null) {
					for (Map.Entry<Permission, String> e: toGrantHeaders(req.getAccessControlList()).entrySet()) {
						switch (e.getKey()) {
						case FullControl:
							b.grantFullControl(e.getValue());
							break;
						case Read:
							b.grantRead(e.getValue());
							break;
						case ReadAcp:
							b.grantReadACP(e.getValue());
							break;
						case WriteAcp:
							b.grantWriteACP(e.getValue());
							break;
						case Write:
							if (extra == null) extra = new LinkedHashMap<String, String>();
							extra.put(Permission.Write.getHeaderName(), e.getValue());
							break;
						}
					}
				}
				b.overrideConfiguration(ovr(extra));

				RequestBody body;
				if (req.getFile() != null) {
					body = RequestBody.fromFile(req.getFile());
				}
				else if (input == null) {
					body = RequestBody.empty();
				}
				else {
					Long len = md.getContentLengthOrNull();
					String ct = m.contentType == null ? "application/octet-stream" : m.contentType;
					if (len == null) {
						// unknown length, the content is buffered (as SDK v1 did). The same request can be sent again (S3.write
						// repeats it after creating a missing bucket), so the buffered content is kept with the request
						if (req.bufferedContent == null) {
							if (input.markSupported()) {
								try {
									input.reset();
								}
								catch (IOException ignore) {
								}
							}
							req.bufferedContent = readAll(input);
						}
						body = RequestBody.fromBytes(req.bufferedContent);
					}
					else body = RequestBody.fromContentProvider(new StreamProvider(input, req.getRequestClientOptions().getReadLimit(), len.longValue()), len.longValue(), ct);
				}
				software.amazon.awssdk.services.s3.model.PutObjectResponse r = c.s3.putObject(b.build(), body);
				PutObjectResult res = new PutObjectResult();
				res.setETag(q(r.eTag()));
				res.setVersionId(r.versionId());
				res.setMetadata(ObjectMetadata.fromHeaders(r.sdkHttpResponse().headers()));
				return res;
			});
		}
		finally {
			// the input stream is not closed here: when the bucket does not exist yet, S3.write sends the same request
			// again after creating the bucket, and that needs the content again (reset to the mark, like SDK v1)
		}
	}

	public CopyObjectResult copyObject(CopyObjectRequest req) {
		return exec(c -> {
			software.amazon.awssdk.services.s3.model.CopyObjectRequest.Builder b = software.amazon.awssdk.services.s3.model.CopyObjectRequest.builder().sourceBucket(req.getSourceBucketName()).sourceKey(req.getSourceKey())
					.sourceVersionId(req.getSourceVersionId()).destinationBucket(req.getDestinationBucketName()).destinationKey(req.getDestinationKey());
			ObjectMetadata nm = req.getNewObjectMetadata();
			String sse = null, kms = null, sc = req.getStorageClass();
			if (nm != null) {
				Meta m = new Meta(nm);
				b.metadataDirective(software.amazon.awssdk.services.s3.model.MetadataDirective.REPLACE);
				if (m.contentType != null) b.contentType(m.contentType);
				if (m.cacheControl != null) b.cacheControl(m.cacheControl);
				if (m.contentDisposition != null) b.contentDisposition(m.contentDisposition);
				if (m.contentEncoding != null) b.contentEncoding(m.contentEncoding);
				if (m.contentLanguage != null) b.contentLanguage(m.contentLanguage);
				if (m.expires != null) b.expires(m.expires);
				if (m.user != null) b.metadata(m.user);
				if (m.redirect != null) b.websiteRedirectLocation(m.redirect);
				sse = m.sse;
				kms = m.kmsKeyId;
				if (sc == null) sc = m.storageClass;
			}
			if (req.getSSEAwsKeyManagementParams() != null) {
				sse = req.getSSEAwsKeyManagementParams().getEncryption();
				if (req.getSSEAwsKeyManagementParams().getAwsKmsKeyId() != null) kms = req.getSSEAwsKeyManagementParams().getAwsKmsKeyId();
			}
			if (sse != null) b.serverSideEncryption(sse);
			if (kms != null) b.ssekmsKeyId(kms);
			if (sc != null) b.storageClass(sc);
			Map<String, String> extra = null;
			if (req.getCannedAccessControlList() != null) b.acl(req.getCannedAccessControlList().toString());
			else if (req.getAccessControlList() != null) {
				for (Map.Entry<Permission, String> e: toGrantHeaders(req.getAccessControlList()).entrySet()) {
					switch (e.getKey()) {
					case FullControl:
						b.grantFullControl(e.getValue());
						break;
					case Read:
						b.grantRead(e.getValue());
						break;
					case ReadAcp:
						b.grantReadACP(e.getValue());
						break;
					case WriteAcp:
						b.grantWriteACP(e.getValue());
						break;
					case Write:
						if (extra == null) extra = new LinkedHashMap<String, String>();
						extra.put(Permission.Write.getHeaderName(), e.getValue());
						break;
					}
				}
			}
			b.overrideConfiguration(ovr(extra));
			software.amazon.awssdk.services.s3.model.CopyObjectResponse r = c.s3.copyObject(b.build());
			CopyObjectResult res = new CopyObjectResult();
			if (r.copyObjectResult() != null) {
				res.setETag(q(r.copyObjectResult().eTag()));
				res.setLastModifiedDate(toDate(r.copyObjectResult().lastModified()));
			}
			res.setVersionId(r.versionId());
			return res;
		});
	}

	public void deleteObject(String bucketName, String key) {
		exec(c -> c.s3.deleteObject(software.amazon.awssdk.services.s3.model.DeleteObjectRequest.builder().bucket(bucketName).key(key).overrideConfiguration(ovr()).build()));
	}

	public void deleteVersion(String bucketName, String key, String versionId) {
		exec(c -> c.s3.deleteObject(software.amazon.awssdk.services.s3.model.DeleteObjectRequest.builder().bucket(bucketName).key(key).versionId(versionId).overrideConfiguration(ovr()).build()));
	}

	/**
	 * deletes the keys with one DeleteObjects request, throws a {@link MultiObjectDeleteException} when one of them
	 * could not be deleted (like SDK v1)
	 */
	public DeleteObjectsResult deleteObjects(DeleteObjectsRequest req) {
		software.amazon.awssdk.services.s3.model.DeleteObjectsResponse r = exec(c -> {
			List<software.amazon.awssdk.services.s3.model.ObjectIdentifier> ids = new ArrayList<software.amazon.awssdk.services.s3.model.ObjectIdentifier>();
			for (KeyVersion kv: req.getKeys()) {
				ids.add(software.amazon.awssdk.services.s3.model.ObjectIdentifier.builder().key(kv.getKey()).versionId(kv.getVersion()).build());
			}
			return c.s3.deleteObjects(software.amazon.awssdk.services.s3.model.DeleteObjectsRequest.builder().bucket(req.getBucketName())
					.delete(software.amazon.awssdk.services.s3.model.Delete.builder().objects(ids).quiet(req.getQuiet()).build()).overrideConfiguration(ovr()).build());
		});
		List<DeleteObjectsResult.DeletedObject> deleted = new ArrayList<DeleteObjectsResult.DeletedObject>();
		for (software.amazon.awssdk.services.s3.model.DeletedObject d: r.deleted()) {
			deleted.add(new DeleteObjectsResult.DeletedObject(d.key(), d.versionId(), Boolean.TRUE.equals(d.deleteMarker()), d.deleteMarkerVersionId()));
		}
		if (!r.errors().isEmpty()) {
			List<MultiObjectDeleteException.DeleteError> errors = new ArrayList<MultiObjectDeleteException.DeleteError>();
			for (software.amazon.awssdk.services.s3.model.S3Error e: r.errors()) {
				errors.add(new MultiObjectDeleteException.DeleteError(e.key(), e.versionId(), e.code(), e.message()));
			}
			MultiObjectDeleteException mode = new MultiObjectDeleteException(errors, deleted);
			mode.setStatusCode(r.sdkHttpResponse().statusCode());
			throw mode;
		}
		return new DeleteObjectsResult(deleted);
	}

	public InitiateMultipartUploadResult initiateMultipartUpload(InitiateMultipartUploadRequest req) {
		return exec(c -> {
			Meta m = new Meta(req.getObjectMetadata());
			software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest.Builder b = software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest.builder().bucket(req.getBucketName()).key(req.getKey());
			if (m.contentType != null) b.contentType(m.contentType);
			if (m.cacheControl != null) b.cacheControl(m.cacheControl);
			if (m.contentDisposition != null) b.contentDisposition(m.contentDisposition);
			if (m.contentEncoding != null) b.contentEncoding(m.contentEncoding);
			if (m.contentLanguage != null) b.contentLanguage(m.contentLanguage);
			if (m.expires != null) b.expires(m.expires);
			if (m.user != null) b.metadata(m.user);
			if (m.redirect != null) b.websiteRedirectLocation(m.redirect);
			String sc = req.getStorageClass() != null ? req.getStorageClass() : m.storageClass;
			if (sc != null) b.storageClass(sc);
			if (req.getSSEAwsKeyManagementParams() != null) {
				b.serverSideEncryption(req.getSSEAwsKeyManagementParams().getEncryption());
				if (req.getSSEAwsKeyManagementParams().getAwsKmsKeyId() != null) b.ssekmsKeyId(req.getSSEAwsKeyManagementParams().getAwsKmsKeyId());
			}
			else {
				if (m.sse != null) b.serverSideEncryption(m.sse);
				if (m.kmsKeyId != null) b.ssekmsKeyId(m.kmsKeyId);
			}
			Map<String, String> extra = null;
			if (req.getCannedACL() != null) b.acl(req.getCannedACL().toString());
			else if (req.getAccessControlList() != null) {
				for (Map.Entry<Permission, String> e: toGrantHeaders(req.getAccessControlList()).entrySet()) {
					switch (e.getKey()) {
					case FullControl:
						b.grantFullControl(e.getValue());
						break;
					case Read:
						b.grantRead(e.getValue());
						break;
					case ReadAcp:
						b.grantReadACP(e.getValue());
						break;
					case WriteAcp:
						b.grantWriteACP(e.getValue());
						break;
					case Write:
						if (extra == null) extra = new LinkedHashMap<String, String>();
						extra.put(Permission.Write.getHeaderName(), e.getValue());
						break;
					}
				}
			}
			b.overrideConfiguration(ovr(extra));
			software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse r = c.s3.createMultipartUpload(b.build());
			InitiateMultipartUploadResult res = new InitiateMultipartUploadResult();
			res.setBucketName(r.bucket() == null ? req.getBucketName() : r.bucket());
			res.setKey(r.key() == null ? req.getKey() : r.key());
			res.setUploadId(r.uploadId());
			return res;
		});
	}

	public UploadPartResult uploadPart(UploadPartRequest req) {
		final InputStream input = req.getInputStream();
		try {
			return exec(c -> {
				software.amazon.awssdk.services.s3.model.UploadPartRequest.Builder b = software.amazon.awssdk.services.s3.model.UploadPartRequest.builder().bucket(req.getBucketName()).key(req.getKey()).uploadId(req.getUploadId())
						.partNumber(req.getPartNumber()).contentLength(req.getPartSize()).overrideConfiguration(ovr());
				if (req.getMd5Digest() != null) b.contentMD5(req.getMd5Digest());
				RequestBody body;
				if (req.getFile() != null) {
					body = RequestBody.fromContentProvider(new FileSectionProvider(req.getFile(), req.getFileOffset(), req.getPartSize()), req.getPartSize(), "application/octet-stream");
				}
				else {
					body = RequestBody.fromContentProvider(new StreamProvider(input, 128 * 1024 + 1, req.getPartSize()), req.getPartSize(), "application/octet-stream");
				}
				software.amazon.awssdk.services.s3.model.UploadPartResponse r = c.s3.uploadPart(b.build(), body);
				UploadPartResult res = new UploadPartResult();
				res.setPartNumber(req.getPartNumber());
				res.setETag(q(r.eTag()));
				return res;
			});
		}
		finally {
			// like SDK v1: a stream is closed after its last part
			if (input != null && req.isLastPart()) {
				try {
					input.close();
				}
				catch (IOException ignore) {
				}
			}
		}
	}

	public CopyPartResult copyPart(CopyPartRequest req) {
		return exec(c -> {
			software.amazon.awssdk.services.s3.model.UploadPartCopyRequest.Builder b = software.amazon.awssdk.services.s3.model.UploadPartCopyRequest.builder().sourceBucket(req.getSourceBucketName()).sourceKey(req.getSourceKey())
					.sourceVersionId(req.getSourceVersionId()).destinationBucket(req.getDestinationBucketName()).destinationKey(req.getDestinationKey()).uploadId(req.getUploadId())
					.partNumber(req.getPartNumber()).overrideConfiguration(ovr());
			if (req.getFirstByte() != null && req.getLastByte() != null) b.copySourceRange("bytes=" + req.getFirstByte() + "-" + req.getLastByte());
			if (req.getMatchingETagConstraint() != null) b.copySourceIfMatch(req.getMatchingETagConstraint());
			software.amazon.awssdk.services.s3.model.UploadPartCopyResponse r = c.s3.uploadPartCopy(b.build());
			CopyPartResult res = new CopyPartResult();
			res.setPartNumber(req.getPartNumber());
			if (r.copyPartResult() != null) {
				res.setETag(q(r.copyPartResult().eTag()));
				res.setLastModifiedDate(toDate(r.copyPartResult().lastModified()));
			}
			return res;
		});
	}

	public CompleteMultipartUploadResult completeMultipartUpload(CompleteMultipartUploadRequest req) {
		return exec(c -> {
			List<PartETag> parts = new ArrayList<PartETag>(req.getPartETags());
			// S3 needs the parts in ascending order (SDK v1 sorted them as well)
			Collections.sort(parts, new Comparator<PartETag>() {
				@Override
				public int compare(PartETag a, PartETag b) {
					return Integer.compare(a.getPartNumber(), b.getPartNumber());
				}
			});
			List<software.amazon.awssdk.services.s3.model.CompletedPart> completed = new ArrayList<software.amazon.awssdk.services.s3.model.CompletedPart>();
			for (PartETag p: parts) {
				completed.add(software.amazon.awssdk.services.s3.model.CompletedPart.builder().partNumber(p.getPartNumber()).eTag(p.getETag()).build());
			}
			software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse r = c.s3.completeMultipartUpload(software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest.builder().bucket(req.getBucketName()).key(req.getKey())
					.uploadId(req.getUploadId()).multipartUpload(software.amazon.awssdk.services.s3.model.CompletedMultipartUpload.builder().parts(completed).build()).overrideConfiguration(ovr()).build());
			CompleteMultipartUploadResult res = new CompleteMultipartUploadResult();
			res.setBucketName(r.bucket() == null ? req.getBucketName() : r.bucket());
			res.setKey(r.key() == null ? req.getKey() : r.key());
			res.setLocation(r.location());
			res.setETag(q(r.eTag()));
			res.setVersionId(r.versionId());
			return res;
		});
	}

	public void abortMultipartUpload(AbortMultipartUploadRequest req) {
		exec(c -> c.s3.abortMultipartUpload(software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest.builder().bucket(req.getBucketName()).key(req.getKey()).uploadId(req.getUploadId())
				.overrideConfiguration(ovr()).build()));
	}

	public MultipartUploadListing listMultipartUploads(ListMultipartUploadsRequest req) {
		return exec(c -> {
			software.amazon.awssdk.services.s3.model.ListMultipartUploadsRequest.Builder b = software.amazon.awssdk.services.s3.model.ListMultipartUploadsRequest.builder().bucket(req.getBucketName()).overrideConfiguration(ovr());
			if (req.getPrefix() != null) b.prefix(req.getPrefix());
			if (req.getKeyMarker() != null) b.keyMarker(req.getKeyMarker());
			if (req.getUploadIdMarker() != null) b.uploadIdMarker(req.getUploadIdMarker());
			if (req.getMaxUploads() != null) b.maxUploads(req.getMaxUploads());
			if (req.getDelimiter() != null) b.delimiter(req.getDelimiter());
			software.amazon.awssdk.services.s3.model.ListMultipartUploadsResponse r = c.s3.listMultipartUploads(b.build());
			MultipartUploadListing l = new MultipartUploadListing();
			l.setBucketName(req.getBucketName());
			l.setPrefix(req.getPrefix());
			l.setKeyMarker(req.getKeyMarker());
			l.setUploadIdMarker(req.getUploadIdMarker());
			l.setNextKeyMarker(r.nextKeyMarker());
			l.setNextUploadIdMarker(r.nextUploadIdMarker());
			l.setTruncated(Boolean.TRUE.equals(r.isTruncated()));
			for (software.amazon.awssdk.services.s3.model.MultipartUpload u: r.uploads()) {
				MultipartUpload mu = new MultipartUpload();
				mu.setKey(u.key());
				mu.setUploadId(u.uploadId());
				mu.setOwner(toOwner(u.owner()));
				mu.setInitiator(toOwner(u.initiator()));
				mu.setStorageClass(u.storageClassAsString());
				mu.setInitiated(toDate(u.initiated()));
				l.getMultipartUploads().add(mu);
			}
			for (software.amazon.awssdk.services.s3.model.CommonPrefix cp: r.commonPrefixes()) {
				l.getCommonPrefixes().add(cp.prefix());
			}
			return l;
		});
	}

	public PartListing listParts(ListPartsRequest req) {
		return exec(c -> {
			software.amazon.awssdk.services.s3.model.ListPartsRequest.Builder b = software.amazon.awssdk.services.s3.model.ListPartsRequest.builder().bucket(req.getBucketName()).key(req.getKey()).uploadId(req.getUploadId()).overrideConfiguration(ovr());
			if (req.getPartNumberMarker() != null) b.partNumberMarker(req.getPartNumberMarker());
			if (req.getMaxParts() != null) b.maxParts(req.getMaxParts());
			software.amazon.awssdk.services.s3.model.ListPartsResponse r = c.s3.listParts(b.build());
			PartListing l = new PartListing();
			l.setBucketName(req.getBucketName());
			l.setKey(req.getKey());
			l.setUploadId(req.getUploadId());
			l.setTruncated(Boolean.TRUE.equals(r.isTruncated()));
			l.setOwner(toOwner(r.owner()));
			l.setInitiator(toOwner(r.initiator()));
			l.setStorageClass(r.storageClassAsString());
			l.setNextPartNumberMarker(r.nextPartNumberMarker());
			for (software.amazon.awssdk.services.s3.model.Part p: r.parts()) {
				PartSummary ps = new PartSummary();
				ps.setPartNumber(p.partNumber() == null ? 0 : p.partNumber().intValue());
				ps.setLastModified(toDate(p.lastModified()));
				ps.setETag(q(p.eTag()));
				ps.setSize(p.size() == null ? 0 : p.size().longValue());
				l.getParts().add(ps);
			}
			return l;
		});
	}

	/////////////////////////////////// presigned URLs ///////////////////////////////////

	public URL generatePresignedUrl(String bucketName, String key, Date expiration) {
		GeneratePresignedUrlRequest req = new GeneratePresignedUrlRequest(bucketName, key);
		req.setExpiration(expiration);
		return generatePresignedUrl(req);
	}

	/**
	 * Presigns a request (query string authentication, SigV4) the same way SDK v1 did: the headers set here (content
	 * type, content md5, server side encryption and the custom headers) are signed and must be sent with the request,
	 * the parameters (version, response header overrides, custom parameters) are part of the URL.
	 */
	public URL generatePresignedUrl(GeneratePresignedUrlRequest req) {
		try {
			long now = System.currentTimeMillis();
			Date expiration = req.getExpiration() != null ? req.getExpiration() : new Date(now + DEFAULT_PRESIGN_EXPIRATION);
			String bucket = req.getBucketName();
			String key = req.getKey();

			URI base = isCustomHost() ? customEndpoint() : URI.create((Boolean.FALSE.equals(ssl) ? "http" : "https") + "://" + awsEndpointHost());
			String baseHost = base.getHost();
			boolean virtual = bucket != null && !bucket.isEmpty() && !isPathStyle() && isDnsBucketName(bucket) && !isIPv4(baseHost);
			StringBuilder path = new StringBuilder();
			String basePath = base.getRawPath();
			if (basePath != null && basePath.length() > 0 && !"/".equals(basePath)) {
				path.append(basePath.endsWith("/") ? basePath.substring(0, basePath.length() - 1) : basePath);
			}
			if (!virtual && bucket != null && !bucket.isEmpty()) path.append('/').append(SdkHttpUtils.urlEncode(bucket));
			path.append('/');
			if (key != null) {
				String k = key.startsWith("/") ? key.substring(1) : key;
				path.append(SdkHttpUtils.urlEncodeIgnoreSlashes(k));
			}

			SdkHttpFullRequest.Builder rb = SdkHttpFullRequest.builder().method(SdkHttpMethod.fromValue(req.getMethod().name())).protocol(base.getScheme())
					.host(virtual ? bucket + "." + baseHost : baseHost).encodedPath(path.toString());
			if (base.getPort() != -1) rb.port(base.getPort());

			if (req.getVersionId() != null) rb.appendRawQueryParameter("versionId", req.getVersionId());
			for (Map.Entry<String, String> e: req.getRequestParameters().entrySet()) {
				rb.appendRawQueryParameter(e.getKey(), e.getValue());
			}

			if (req.getContentType() != null) rb.putHeader(Headers.CONTENT_TYPE, req.getContentType());
			if (req.getContentMd5() != null) rb.putHeader(Headers.CONTENT_MD5, req.getContentMd5());
			SSECustomerKey sseKey = req.getSSECustomerKey();
			if (sseKey != null) {
				if (sseKey.getAlgorithm() != null) rb.putHeader(Headers.SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM, sseKey.getAlgorithm());
				rb.putHeader(Headers.SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY, sseKey.getKey());
				String md5 = sseKey.getMd5();
				if (md5 == null) md5 = Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(Base64.getDecoder().decode(sseKey.getKey())));
				rb.putHeader(Headers.SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5, md5);
			}
			if (req.getSSEAlgorithm() != null) rb.putHeader(Headers.SERVER_SIDE_ENCRYPTION, req.getSSEAlgorithm().getAlgorithm());
			if (req.getKmsCmkId() != null) rb.putHeader(Headers.SERVER_SIDE_ENCRYPTION_AWS_KMS_KEYID, req.getKmsCmkId());
			for (Map.Entry<String, String> e: req.getCustomRequestHeaders().entrySet()) {
				rb.putHeader(e.getKey(), e.getValue());
			}
			if (req.getResponseHeaders() != null) {
				for (Map.Entry<String, String> e: req.getResponseHeaders().toParameters().entrySet()) {
					rb.appendRawQueryParameter(e.getKey(), e.getValue());
				}
			}

			String signingRegion = region == null ? US_EAST_1 : S3.toString(region);
			long seconds = (expiration.getTime() - now) / 1000L;
			AwsCredentials creds = credentialsProvider().resolveCredentials();
			SdkHttpFullRequest unsigned = rb.build();
			SignedRequest signed = AwsV4HttpSigner.create().sign(r -> r.identity(creds).request(unsigned).payload(null)
					.putProperty(AwsV4FamilyHttpSigner.SERVICE_SIGNING_NAME, "s3").putProperty(AwsV4HttpSigner.REGION_NAME, signingRegion)
					.putProperty(AwsV4FamilyHttpSigner.AUTH_LOCATION, AwsV4FamilyHttpSigner.AuthLocation.QUERY_STRING)
					.putProperty(AwsV4FamilyHttpSigner.EXPIRATION_DURATION, Duration.ofSeconds(seconds)).putProperty(AwsV4FamilyHttpSigner.DOUBLE_URL_ENCODE, false)
					.putProperty(AwsV4FamilyHttpSigner.NORMALIZE_PATH, false).putProperty(AwsV4FamilyHttpSigner.PAYLOAD_SIGNING_ENABLED, false));
			return signed.request().getUri().toURL();
		}
		catch (AmazonClientException e) {
			throw e;
		}
		catch (RuntimeException e) {
			throw convert(new org.lucee.extension.resource.s3.model.SdkClientException(e.getMessage(), e));
		}
		catch (Exception e) {
			throw new org.lucee.extension.resource.s3.model.SdkClientException(e.getMessage(), e);
		}
	}

	/**
	 * a bucket name that can be used as host name (virtual host style), see BucketNameUtils.isDNSBucketName of SDK v1
	 */
	static boolean isDnsBucketName(String name) {
		if (name == null || name.length() < 3 || name.length() > 63) return false;
		if (isIPv4(name)) return false;
		char prev = 0;
		for (int i = 0; i < name.length(); i++) {
			char c = name.charAt(i);
			if (c >= 'A' && c <= 'Z') return false;
			if (c == ' ' || c == '\t' || c == '\r' || c == '\n') return false;
			if (c == '.') {
				if (prev == 0 || prev == '.' || prev == '-') return false;
			}
			else if (c == '-') {
				if (prev == 0 || prev == '.') return false;
			}
			else if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'))) return false;
			prev = c;
		}
		return prev != '.' && prev != '-';
	}

	private static boolean isIPv4(String host) {
		if (host == null) return false;
		String[] parts = host.split("\\.", -1);
		if (parts.length != 4) return false;
		for (String p: parts) {
			if (p.isEmpty() || p.length() > 3) return false;
			for (int i = 0; i < p.length(); i++)
				if (!Character.isDigit(p.charAt(i))) return false;
			if (Integer.parseInt(p) > 255) return false;
		}
		return true;
	}

	/////////////////////////////////// request bodies ///////////////////////////////////

	private static byte[] readAll(InputStream in) {
		try {
			ByteArrayOutputStream baos = new ByteArrayOutputStream();
			byte[] buffer = new byte[8192];
			int len;
			while ((len = in.read(buffer)) != -1) {
				baos.write(buffer, 0, len);
			}
			return baos.toByteArray();
		}
		catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	/**
	 * the content of a request from a stream the caller owns: the SDK must not close it, and a retry resets it to the
	 * mark (up to readLimit bytes, as SDK v1 did with the read limit of the request)
	 */
	private static final class StreamProvider implements ContentStreamProvider {
		private final InputStream in;
		private final int readLimit;
		private final long length;
		private boolean first = true;

		StreamProvider(InputStream in, int readLimit, long length) {
			this.in = in;
			this.readLimit = readLimit;
			this.length = length;
			// mark before the first attempt, so the content can be sent again when the caller repeats the request
			if (in.markSupported()) in.mark(readLimit);
			this.first = false;
		}

		@Override
		public InputStream newStream() {
			if (first) {
				first = false;
				if (in.markSupported()) in.mark(readLimit);
			}
			else {
				if (!in.markSupported()) throw new IllegalStateException("the content stream does not support a reset, the request cannot be retried");
				try {
					in.reset();
					in.mark(readLimit);
				}
				catch (IOException e) {
					throw new UncheckedIOException("the content stream cannot be reset (more than " + readLimit + " bytes were read), the request cannot be retried", e);
				}
			}
			return new BoundedStream(in, length);
		}
	}

	/**
	 * a section of a file (a part of a multipart upload), every retry reads the section again
	 */
	private static final class FileSectionProvider implements ContentStreamProvider {
		private final File file;
		private final long offset;
		private final long length;
		private InputStream current;

		FileSectionProvider(File file, long offset, long length) {
			this.file = file;
			this.offset = offset;
			this.length = length;
		}

		@Override
		public synchronized InputStream newStream() {
			try {
				if (current != null) current.close();
				FileInputStream fis = new FileInputStream(file);
				long skip = offset;
				while (skip > 0) {
					long n = fis.skip(skip);
					if (n <= 0) break;
					skip -= n;
				}
				current = fis;
				return new BoundedStream(fis, length) {
					@Override
					public void close() throws IOException {
						fis.close();
					}
				};
			}
			catch (IOException e) {
				throw new UncheckedIOException(e);
			}
		}
	}

	/**
	 * reads at most length bytes of the stream, closing it does not close the stream
	 */
	private static class BoundedStream extends FilterInputStream {
		private long remaining;

		BoundedStream(InputStream in, long length) {
			super(in);
			this.remaining = length;
		}

		@Override
		public int read() throws IOException {
			if (remaining <= 0) return -1;
			int b = super.read();
			if (b != -1) remaining--;
			return b;
		}

		@Override
		public int read(byte[] b, int off, int len) throws IOException {
			if (remaining <= 0) return -1;
			int n = super.read(b, off, (int) Math.min(len, remaining));
			if (n > 0) remaining -= n;
			return n;
		}

		@Override
		public long skip(long n) throws IOException {
			long s = super.skip(Math.min(n, remaining));
			if (s > 0) remaining -= s;
			return s;
		}

		@Override
		public int available() throws IOException {
			return (int) Math.min(super.available(), remaining);
		}

		@Override
		public boolean markSupported() {
			return false;
		}

		@Override
		public void close() throws IOException {
			// the stream belongs to the caller
		}
	}

	/////////////////////////////////// lifecycle (LDEV-7004) ///////////////////////////////////

	/**
	 * closes the current inner client; an operation that runs into the closed client after this creates a new one
	 */
	public void shutdown() {
		Inner c = client;
		if (c != null) {
			try {
				c.close();
			}
			catch (Exception e) {
				if (log != null) log.error("S3", e);
			}
		}
	}

	private synchronized void removeFromPool() {
		if (removedFromPool) return;
		removedFromPool = true;
		retire(client, log);
	}

	/**
	 * LDEV-7004: called when an operation with the inner client <code>failed</code> threw an exception. If the
	 * exception shows that the connection pool of that client is shut down, the inner client is replaced (once, by the
	 * first thread that gets here with it) and the client to retry with is returned, otherwise the exception is thrown.
	 */
	private Inner retry(Inner failed, RuntimeException e) {
		if (!isPoolShutdown(e)) throw e;
		if (log != null) {
			// expected when a thread still holds a wrapper that expired and whose retired client was shut down in the
			// meantime, so no warning for that case
			if (removedFromPool) log.debug("S3", "retry with a new client, the client of the expired wrapper was shut down: " + e);
			else log.log(Log.LEVEL_WARN, "S3", e);
		}
		return invalidateAmazonS3(failed);
	}

	/**
	 * true if the exception (or one of its causes) shows that the connection pool of the client was shut down: an
	 * IllegalStateException, "Connection pool shut down" or a failed lease of a connection from the pool, which the AWS
	 * SDK wraps in a SdkClientException.
	 */
	static boolean isPoolShutdown(Throwable t) {
		if (t instanceof IllegalStateException) return true;
		int depth = 0;
		while (t != null && depth++ < 20) {
			String msg = t.getMessage();
			if (msg != null && msg.indexOf("Connection pool shut down") != -1) return true;
			if (t.getClass().getName().endsWith(".RequestAbortedException") && msg != null && msg.indexOf("Request execution failed") != -1) return true;
			if (t instanceof IllegalStateException && msg != null && (msg.indexOf("shut down") != -1 || msg.indexOf("closed") != -1)) return true;
			if (t.getCause() == t) break;
			t = t.getCause();
		}
		return false;
	}

	/**
	 * LDEV-7004: replaces the inner client, but only if it is still the instance that failed. Threads that failed with
	 * the same instance at the same time wait here and then use the replacement created by the first one, so a freshly
	 * created client is never replaced or shut down. The failed client is retired, not shut down: if the failure was not
	 * a shut down pool, other threads can still use it.
	 */
	private Inner invalidateAmazonS3(Inner failed) {
		synchronized (this) {
			Inner current = client;
			if (current != failed && current != null) return current; // already replaced by another thread
			Inner fresh;
			try {
				fresh = create();
			}
			catch (Exception e) {
				if (log != null) log.error("S3", e);
				throw new AmazonS3Exception("failed to invalidate client", e);
			}
			client = fresh;
			retire(failed, log);
			// this wrapper is no longer in the pool, so nothing else would ever shut down the new client
			if (removedFromPool) retire(fresh, log);
			return fresh;
		}
	}

	private static void retire(Inner client, Log log) {
		if (client == null) return;
		synchronized (retired) {
			// never queue the same client twice (identity, not equals)
			for (Retired r: retired) {
				if (r.client == client) return;
			}
			retired.add(new Retired(client, System.currentTimeMillis(), log));
		}
	}

	/**
	 * LDEV-7004: shuts down the retired clients that are no longer used: their connection pool has no leased connection
	 * and no thread waiting for one, and they are retired for at least RETIRED_MIN_AGE (or for RETIRED_MAX_AGE in any
	 * case). Runs at most once a second unless forced.
	 * 
	 * @return number of clients shut down
	 */
	static int shutdownRetired(long now, boolean force) {
		if (retired.isEmpty()) return 0;
		if (!force && now - lastShutdownRetired < SHUTDOWN_RETIRED_INTERVAL) return 0;
		int count = 0;
		synchronized (retired) {
			lastShutdownRetired = now;
			Iterator<Retired> it = retired.iterator();
			while (it.hasNext()) {
				Retired r = it.next();
				if (r.canShutdown(now)) {
					it.remove();
					r.shutdownQuietly();
					count++;
				}
			}
		}
		return count;
	}

	/**
	 * number of connections of the client's connection pool that are leased or waited for, -1 if this cannot be read.
	 * The HTTP client of the SDK does not expose its connection manager, so it is read by reflection
	 * (ApacheHttpClient.httpClient -&gt; getHttpClientConnectionManager().getTotalStats()).
	 */
	static int busyConnections(Inner client) {
		return busyConnections(client, null);
	}

	private static int busyConnections(Inner client, Log log) {
		try {
			Object apache = getField(client.http, "httpClient");
			Object cm = invoke(apache, "getHttpClientConnectionManager");
			Object stats = invoke(cm, "getTotalStats");
			return ((Number) invoke(stats, "getLeased")).intValue() + ((Number) invoke(stats, "getPending")).intValue();
		}
		catch (Exception e) {
			if (log != null && !poolStatsFallbackLogged) {
				poolStatsFallbackLogged = true;
				log.info("S3", "cannot read the connection pool state of a retired S3 client, it is shut down " + (RETIRED_UNKNOWN_STATE_AGE / 1000)
						+ " seconds after it was retired (logged once): " + e);
			}
			return -1;
		}
	}

	private static Object getField(Object obj, String name) throws Exception {
		Class<?> clazz = obj.getClass();
		while (clazz != null) {
			try {
				Field f = clazz.getDeclaredField(name);
				f.setAccessible(true);
				Object val = f.get(obj);
				if (val == null) throw new NullPointerException(name);
				return val;
			}
			catch (NoSuchFieldException nsfe) {
				clazz = clazz.getSuperclass();
			}
		}
		throw new NoSuchFieldException(name);
	}

	private static Object invoke(Object obj, String name) throws Exception {
		Method m = obj.getClass().getMethod(name);
		m.setAccessible(true);
		return m.invoke(obj);
	}

	private static final class Retired {
		private final Inner client;
		private final long since;
		private final Log log;

		private Retired(Inner client, long since, Log log) {
			this.client = client;
			this.since = since;
			this.log = log;
		}

		private boolean canShutdown(long now) {
			long age = now - since;
			if (age >= RETIRED_MAX_AGE) return true;
			if (age < RETIRED_MIN_AGE) return false;
			int busy = busyConnections(client, log);
			if (busy == -1) return age >= RETIRED_UNKNOWN_STATE_AGE;
			return busy == 0;
		}

		private void shutdownQuietly() {
			try {
				client.close();
			}
			catch (Exception e) {
				if (log != null) log.error("S3", e);
			}
		}
	}

	public void release() throws S3Exception {
		// FUTURE remove method
	}

}
