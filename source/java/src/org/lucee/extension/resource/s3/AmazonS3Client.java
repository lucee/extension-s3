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
import java.util.function.Function;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;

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
import software.amazon.awssdk.core.exception.SdkClientException;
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
 * own HTTP connection pool. The operations use the types of the SDK directly (see call), this class only adds what
 * the extension needs on top: the pool of clients, credentials, regions and endpoints, and the error details SDK v1
 * reported.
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
		public software.amazon.awssdk.services.s3.model.HeadObjectResponse headObject(String bucketName, String key) {
			return s3.headObject(software.amazon.awssdk.services.s3.model.HeadObjectRequest.builder().bucket(bucketName).key(key).build());
		}

		// LDEV-7161: the transfer manager of this inner client, created on first use and closed with it
		volatile S3Transfers.Holder transfers;
		volatile boolean transferUnavailable;

		void close() {
			S3Transfers.Holder h = transfers;
			if (h != null) {
				transfers = null;
				h.close();
			}
			try {
				s3.close();
			}
			finally {
				// passed to the builder, so the SDK client does not close it
				http.close();
			}
		}
	}

	/**
	 * LDEV-7161: the transfer manager of the current inner client, null when no async client can be created. It is
	 * created once per inner client and closed when that client is shut down.
	 */
	S3Transfers.Holder transfers() {
		Inner c = client;
		if (c == null || c.transferUnavailable) return null;
		S3Transfers.Holder h = c.transfers;
		long partSize = S3Transfers.partSize(), threshold = S3Transfers.threshold();
		String suffix = "|" + partSize + "|" + threshold;
		if (h != null && h.key.endsWith(suffix)) return h;
		synchronized (this) {
			h = c.transfers;
			if (h != null && h.key.endsWith(suffix)) return h;
			S3Transfers.Holder fresh = S3Transfers.create(transferConfig(partSize, threshold));
			if (fresh == null) {
				c.transferUnavailable = true;
				return null;
			}
			c.transfers = fresh;
			if (h != null) h.close();
			return fresh;
		}
	}

	private S3Transfers.Config transferConfig(long partSize, long threshold) {
		URI endpoint = null;
		String regionName;
		boolean explicit;
		if (isCustomHost()) {
			endpoint = customEndpoint();
			regionName = region == null ? US_EAST_1 : S3.toString(region);
			explicit = true;
		}
		else {
			if (Boolean.FALSE.equals(ssl)) endpoint = URI.create("http://" + awsEndpointHost());
			regionName = region == null ? US_EAST_1 : region.getName();
			explicit = region != null;
		}
		return new S3Transfers.Config(credentialsProvider(), regionName, explicit, endpoint, isPathStyle(), log, partSize, threshold);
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

	/**
	 * the name of the region of the client, null if none is defined
	 */
	public String getRegionName() {
		return region == null ? null : region.getName();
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
	public AwsCredentials getCredentials() {
		try {
			return credentialsProvider().resolveCredentials();
		}
		catch (RuntimeException e) {
			throw normalize(e);
		}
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
								+ "the ~/.aws credentials or config profile (including SSO and assume-role profiles), a web identity token (AWS_WEB_IDENTITY_TOKEN_FILE / AWS_ROLE_ARN), "
								+ "container credentials (ECS task role, EKS pod identity), or an EC2 instance role).")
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

	/**
	 * all buckets of the account and its owner (all pages merged into one response)
	 */
	public software.amazon.awssdk.services.s3.model.ListBucketsResponse listBuckets() {
		software.amazon.awssdk.services.s3.model.ListBucketsResponse first = null;
		java.util.List<software.amazon.awssdk.services.s3.model.Bucket> all = null;
		String token = null;
		do {
			final String t = token;
			software.amazon.awssdk.services.s3.model.ListBucketsResponse r = call(c -> c.listBuckets(b -> b.continuationToken(t).overrideConfiguration(ovr())));
			if (first == null) first = r;
			else {
				if (all == null) all = new java.util.ArrayList<software.amazon.awssdk.services.s3.model.Bucket>(first.buckets());
				all.addAll(r.buckets());
			}
			token = r.continuationToken();
		}
		while (token != null && !token.isEmpty());
		return all == null ? first : first.toBuilder().buckets(all).continuationToken(null).build();
	}

	/**
	 * runs an operation with the SDK client of this configuration; if the connection pool of that client turns out to be
	 * shut down (LDEV-7004), once more with a new one. An error response of the service is thrown as AwsServiceException
	 * carrying the error code, message and request ids SDK v1 reported (see normalize), other exceptions as they are.
	 */
	public <T> T call(Function<S3Client, T> op) {
		Inner c = client;
		try {
			return op.apply(c.s3);
		}
		catch (RuntimeException e) {
			Inner fresh;
			try {
				fresh = retry(c, e);
			}
			catch (RuntimeException re) {
				throw normalize(re);
			}
			try {
				return op.apply(fresh.s3);
			}
			catch (RuntimeException e2) {
				throw normalize(e2);
			}
		}
	}

	/**
	 * the request timeout of the current call (argument requestTimeout of the functions): the limit of one HTTP attempt
	 * and of the whole request including the retries
	 */
	public static AwsRequestOverrideConfiguration ovr() {
		return ovr(null);
	}

	/**
	 * the request timeout of the current call and additional headers of the request
	 */
	public static AwsRequestOverrideConfiguration ovr(Map<String, String> headers) {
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

	/////////////////////////////////// errors ///////////////////////////////////

	// the service name of an error that went through normalize
	private static final String SERVICE_NAME = "Amazon S3";
	public static final String HEADER_BUCKET_REGION = "x-amz-bucket-region";
	private static final String HEADER_REQUEST_ID = "x-amz-request-id";
	private static final String HEADER_EXTENDED_REQUEST_ID = "x-amz-id-2";

	/**
	 * An error response of the service with the error code, message and request ids read the way SDK v1 did: from the
	 * error document, or, without one (HEAD), from the status line ("404 Not Found") and the response headers. The SDK
	 * exception is the cause.
	 */
	static RuntimeException normalize(RuntimeException e) {
		if (!(e instanceof AwsServiceException)) return e;
		AwsServiceException se = (AwsServiceException) e;
		AwsErrorDetails details = se.awsErrorDetails();
		if (details != null && SERVICE_NAME.equals(details.serviceName())) return e;
		SdkHttpResponse rsp = details == null ? null : details.sdkHttpResponse();
		int status = se.statusCode();
		String raw = raw(details);
		Element error = raw == null ? null : parseError(raw);
		String code = null, message = null, requestId = null, hostId = null;
		if (error != null) {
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
			}
		}
		else if (details != null && !isEmpty(details.errorCode()) && !Boolean.TRUE.equals(S3HttpPoolMonitor.isHeadFailure(se))) {
			// the SDK parsed the error document, but the raw body was not kept (for example CopyObject)
			message = details.errorMessage();
			code = details.errorCode();
			requestId = se.requestId();
			if (se instanceof software.amazon.awssdk.services.s3.model.S3Exception) hostId = ((software.amazon.awssdk.services.s3.model.S3Exception) se).extendedRequestId();
		}
		else {
			// no error document (HEAD) or one that cannot be parsed: what the status line and the headers tell
			String statusText = rsp == null ? null : rsp.statusText().orElse(null);
			if (statusText == null) statusText = reasonPhrase(status);
			message = statusText;
			code = status + " " + statusText;
			if (rsp != null) {
				requestId = rsp.firstMatchingHeader(HEADER_REQUEST_ID).orElse(null);
				hostId = rsp.firstMatchingHeader(HEADER_EXTENDED_REQUEST_ID).orElse(null);
			}
		}
		software.amazon.awssdk.services.s3.model.S3Exception ex = (software.amazon.awssdk.services.s3.model.S3Exception) software.amazon.awssdk.services.s3.model.S3Exception.builder()
				.awsErrorDetails(AwsErrorDetails.builder().errorCode(code).errorMessage(message).serviceName(SERVICE_NAME).sdkHttpResponse(rsp)
						.rawResponse(details == null ? null : details.rawResponse()).build())
				.message(message).statusCode(status).requestId(requestId).extendedRequestId(hostId).cause(se).build();
		ex.setStackTrace(se.getStackTrace());
		return ex;
	}

	/**
	 * the error code (NoSuchKey, AccessDenied, ... or "404 Not Found" for a response without error document)
	 */
	public static String errorCode(AwsServiceException se) {
		AwsErrorDetails d = se.awsErrorDetails();
		return d == null ? null : d.errorCode();
	}

	/**
	 * the message of the error document (or the status text)
	 */
	public static String errorMessage(AwsServiceException se) {
		AwsErrorDetails d = se.awsErrorDetails();
		return d == null ? null : d.errorMessage();
	}

	/**
	 * the error document as it was received, null if there is none
	 */
	public static String errorResponseXml(AwsServiceException se) {
		return raw(se.awsErrorDetails());
	}

	public static String extendedRequestId(AwsServiceException se) {
		if (se instanceof software.amazon.awssdk.services.s3.model.S3Exception) return ((software.amazon.awssdk.services.s3.model.S3Exception) se).extendedRequestId();
		return null;
	}

	/**
	 * the error was the response to a HEAD request (it has no error document)
	 */
	public static boolean isHeadRequest(AwsServiceException se) {
		Throwable t = se.getCause() instanceof AwsServiceException ? se.getCause() : se;
		return Boolean.TRUE.equals(S3HttpPoolMonitor.isHeadFailure(t));
	}

	/**
	 * the message as SDK v1 formatted it
	 */
	public static String legacyMessage(AwsServiceException se) {
		return errorMessage(se) + " (Service: " + SERVICE_NAME + "; Status Code: " + se.statusCode() + "; Error Code: " + errorCode(se) + "; Request ID: " + se.requestId()
				+ "; S3 Extended Request ID: " + extendedRequestId(se) + "; Proxy: null)";
	}

	/**
	 * the elements of the error document other than Code, Message, RequestId and HostId, and the region of the bucket if
	 * the response names it (as SDK v1 reported them), null if there are none
	 */
	public static Map<String, String> additionalDetails(AwsServiceException se) {
		AwsErrorDetails details = se.awsErrorDetails();
		SdkHttpResponse rsp = details == null ? null : details.sdkHttpResponse();
		Map<String, String> additional = new LinkedHashMap<String, String>();
		addDetail(additional, HEADER_BUCKET_REGION, rsp == null ? null : rsp.firstMatchingHeader(HEADER_BUCKET_REGION).orElse(null));
		String raw = raw(details);
		Element error = raw == null ? null : parseError(raw);
		if (error != null) {
			NodeList children = error.getChildNodes();
			for (int i = 0; i < children.getLength(); i++) {
				Node n = children.item(i);
				if (!(n instanceof Element)) continue;
				String name = n.getLocalName() == null ? n.getNodeName() : n.getLocalName();
				if ("Message".equals(name) || "Code".equals(name) || "RequestId".equals(name) || "HostId".equals(name)) continue;
				addDetail(additional, name, n.getTextContent() == null ? null : n.getTextContent().trim());
			}
		}
		return additional.isEmpty() ? null : additional;
	}

	private static String raw(AwsErrorDetails details) {
		String raw = null;
		try {
			if (details != null && details.rawResponse() != null) raw = details.rawResponse().asUtf8String();
		}
		catch (Exception ignore) {
		}
		if (raw != null && raw.trim().isEmpty()) raw = null;
		return raw;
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

	/////////////////////////////////// presigned URLs ///////////////////////////////////

	/**
	 * Presigns a request (query string authentication, SigV4) the same way SDK v1 did: the headers passed are signed and
	 * must be sent with the request, the parameters (version, response header overrides, custom parameters) are part of
	 * the URL.
	 */
	public URL presign(SdkHttpMethod method, String bucket, String key, Date expiration, Map<String, String> headers, Map<String, String> parameters) {
		long now = System.currentTimeMillis();
		if (expiration == null) expiration = new Date(now + DEFAULT_PRESIGN_EXPIRATION);
		try {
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
			SdkHttpFullRequest.Builder rb = SdkHttpFullRequest.builder().method(method).protocol(base.getScheme()).host(virtual ? bucket + "." + baseHost : baseHost)
					.encodedPath(path.toString());
			if (base.getPort() != -1) rb.port(base.getPort());
			if (parameters != null) {
				for (Map.Entry<String, String> e: parameters.entrySet()) {
					rb.appendRawQueryParameter(e.getKey(), e.getValue());
				}
			}
			if (headers != null) {
				for (Map.Entry<String, String> e: headers.entrySet()) {
					rb.putHeader(e.getKey(), e.getValue());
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
		catch (SdkException e) {
			throw normalize(e);
		}
		catch (RuntimeException e) {
			throw SdkClientException.create(e.getMessage(), e);
		}
		catch (Exception e) {
			throw SdkClientException.create(e.getMessage(), e);
		}
	}

	/**
	 * a bucket name that can be used as host name (virtual host style), see BucketNameUtils.isDNSBucketName of SDK v1
	 */
	public static boolean isDnsBucketName(String name) {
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

	/**
	 * the content of a request from a stream the caller owns, see StreamProvider
	 */
	public static RequestBody streamBody(InputStream in, int readLimit, long length, String contentType) {
		return RequestBody.fromContentProvider(new StreamProvider(in, readLimit, length), length, contentType);
	}

	/**
	 * a section of a file as content of a request (a part of a multipart upload)
	 */
	public static RequestBody fileSectionBody(File file, long offset, long length) {
		return RequestBody.fromContentProvider(new FileSectionProvider(file, offset, length), length, "application/octet-stream");
	}

	public static byte[] readAll(InputStream in) {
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

		StreamProvider(InputStream in, int readLimit, long length) {
			this.in = in;
			this.readLimit = readLimit;
			this.length = length;
			// mark before the first attempt, so the content can be sent again when the caller repeats the request
			if (in.markSupported()) in.mark(readLimit);
		}

		@Override
		public InputStream newStream() {
			// the stream is marked before the first attempt (constructor), so every attempt, the first one included, starts at the mark
			if (!in.markSupported()) throw new IllegalStateException("the content stream does not support a reset, the request cannot be retried");
			try {
				in.reset();
				in.mark(readLimit);
			}
			catch (IOException e) {
				throw new UncheckedIOException("the content stream cannot be reset (more than " + readLimit + " bytes were read), the request cannot be retried", e);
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
				throw SdkClientException.create("failed to invalidate client", e);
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
