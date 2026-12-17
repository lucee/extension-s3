package org.lucee.extension.resource.s3.facade;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.http.ContentStreamProvider;
import software.amazon.awssdk.http.ExecutableHttpRequest;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.HttpExecuteResponse;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpFullRequest;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.http.auth.aws.signer.AwsV4FamilyHttpSigner;
import software.amazon.awssdk.http.auth.aws.signer.AwsV4HttpSigner;
import software.amazon.awssdk.http.auth.spi.signer.SignedRequest;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.AwsSessionCredentialsIdentity;

/**
 * Internal support for the aws-cfml compatible component org.lucee.extension.s3.S3Client (LDEV-7168).
 *
 * The component builds the S3 REST requests like aws-cfml does; this class signs them with the SigV4 signer of the AWS
 * SDK v2 and sends them with the SDK's Apache HTTP client, so the component gets the raw status, headers and body of
 * every S3 response (aws-cfml response shape).
 *
 * Credentials: explicit keys, or (when no keys are given) the AWS default credential chain only. The application
 * settings (this.s3 / this.vfs.s3) and the LUCEE_S3_* variables of the extension are never used here.
 */
public final class FacadeSupport {

	private static volatile SdkHttpClient http;
	private static volatile AwsCredentialsProvider chain;
	private static volatile ScheduledExecutorService timer;

	private FacadeSupport() {
	}

	private static SdkHttpClient http() {
		if (http == null) {
			synchronized (FacadeSupport.class) {
				if (http == null) http = ApacheHttpClient.builder().maxConnections(50).socketTimeout(Duration.ofMinutes(5)).build();
			}
		}
		return http;
	}

	private static AwsCredentialsProvider chain() {
		if (chain == null) {
			synchronized (FacadeSupport.class) {
				if (chain == null) chain = DefaultCredentialsProvider.builder().build();
			}
		}
		return chain;
	}

	private static ScheduledExecutorService timer() {
		if (timer == null) {
			synchronized (FacadeSupport.class) {
				if (timer == null) timer = Executors.newSingleThreadScheduledExecutor(r -> {
					Thread t = new Thread(r, "lucee-s3-facade-timeout");
					t.setDaemon(true);
					return t;
				});
			}
		}
		return timer;
	}

	private static boolean isEmpty(String str) {
		return str == null || str.isEmpty();
	}

	/**
	 * explicit credentials, or the AWS default credential chain when key and secret are both empty
	 */
	public static AwsCredentialsIdentity credentials(String key, String secret, String token) {
		if (isEmpty(key) && isEmpty(secret)) {
			AwsCredentials c = chain().resolveCredentials();
			return c;
		}
		if (isEmpty(key) || isEmpty(secret)) throw new IllegalArgumentException("both an access key and a secret key are needed");
		if (!isEmpty(token)) return AwsSessionCredentials.create(key, secret, token);
		return AwsBasicCredentials.create(key, secret);
	}

	public static Map<String, String> credentialsAsMap(AwsCredentialsIdentity c) {
		Map<String, String> m = new LinkedHashMap<>();
		m.put("awsKey", c.accessKeyId());
		m.put("awsSecretKey", c.secretAccessKey());
		m.put("token", (c instanceof AwsSessionCredentialsIdentity) ? ((AwsSessionCredentialsIdentity) c).sessionToken() : "");
		return m;
	}

	private static String setting(String name) {
		String v = System.getenv(name);
		if (isEmpty(v)) v = System.getProperty(name);
		return v == null ? "" : v.trim();
	}

	/**
	 * region like aws-cfml: AWS_DEFAULT_REGION (environment or system property), then the region of the profile
	 * (AWS_PROFILE, default "default") in the AWS config file (AWS_CONFIG_FILE, default ~/.aws/config), then us-east-1
	 */
	public static String defaultRegion() {
		String region = setting("AWS_DEFAULT_REGION");
		if (!isEmpty(region)) return region;
		try {
			String profile = setting("AWS_PROFILE");
			if (isEmpty(profile)) profile = "default";
			String file = setting("AWS_CONFIG_FILE");
			Path path = isEmpty(file) ? Paths.get(System.getProperty("user.home"), ".aws", "config") : Paths.get(file);
			if (Files.isRegularFile(path)) {
				List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
				boolean in = false;
				for (String line: lines) {
					String l = line.trim();
					if (l.startsWith("[") && l.endsWith("]")) {
						String name = l.substring(1, l.length() - 1).trim();
						in = name.equals(profile) || name.equals("profile " + profile);
						continue;
					}
					if (in) {
						int index = l.indexOf('=');
						if (index > 0 && l.substring(0, index).trim().equalsIgnoreCase("region")) {
							String r = l.substring(index + 1).trim();
							if (!r.isEmpty()) return r;
						}
					}
				}
			}
		}
		catch (Exception e) {
			// no readable config file, use the default
		}
		return "us-east-1";
	}

	/** encodes a path like aws-cfml (RFC 3986 unreserved characters and the slash stay as they are) */
	public static String encodePath(String path) {
		if (isEmpty(path)) return "/";
		StringBuilder sb = new StringBuilder();
		for (byte b: path.getBytes(StandardCharsets.UTF_8)) {
			int c = b & 0xff;
			if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~' || c == '/') {
				sb.append((char) c);
			}
			else {
				sb.append('%').append(Character.toUpperCase(Character.forDigit(c >> 4, 16))).append(Character.toUpperCase(Character.forDigit(c & 0xf, 16)));
			}
		}
		if (sb.length() == 0 || sb.charAt(0) != '/') sb.insert(0, '/');
		return sb.toString();
	}

	private static SdkHttpFullRequest.Builder request(String method, boolean ssl, String host, String path, Map<String, String> query, Map<String, String> headers) {
		String h = host;
		int port = -1;
		int index = h.lastIndexOf(':');
		if (index > 0 && h.indexOf(']') < index) {
			port = Integer.parseInt(h.substring(index + 1));
			h = h.substring(0, index);
		}
		SdkHttpFullRequest.Builder b = SdkHttpFullRequest.builder().method(SdkHttpMethod.fromValue(method.toUpperCase())).protocol(ssl ? "https" : "http").host(h)
				.encodedPath(encodePath(path));
		if (port > 0) b.port(port);
		if (query != null) for (Entry<String, String> e: query.entrySet()) {
			b.putRawQueryParameter(e.getKey(), e.getValue() == null ? "" : e.getValue());
		}
		if (headers != null) for (Entry<String, String> e: headers.entrySet()) {
			// the signer calculates the payload hash itself
			if ("x-amz-content-sha256".equalsIgnoreCase(e.getKey()) || "host".equalsIgnoreCase(e.getKey())) continue;
			b.putHeader(e.getKey(), e.getValue() == null ? "" : e.getValue());
		}
		return b;
	}

	/**
	 * signs and sends a request
	 * 
	 * @return statusCode (Integer), statusText, headers (header name to value, repeated headers joined with ", "), body
	 *         (byte[])
	 */
	public static Map<String, Object> execute(String method, boolean ssl, String host, String path, Map<String, String> query, Map<String, String> headers, byte[] body,
			String region, AwsCredentialsIdentity credentials, long timeoutMillis) throws Exception {
		SdkHttpFullRequest.Builder b = request(method, ssl, host, path, query, headers);
		ContentStreamProvider payload = null;
		if (body != null && body.length > 0) {
			payload = ContentStreamProvider.fromByteArray(body);
			b.putHeader("Content-Length", Integer.toString(body.length));
		}
		else if ("PUT".equalsIgnoreCase(method) || "POST".equalsIgnoreCase(method)) {
			b.putHeader("Content-Length", "0");
		}
		SdkHttpFullRequest unsigned = b.build();
		final ContentStreamProvider p = payload;
		SignedRequest signed = AwsV4HttpSigner.create().sign(r -> r.identity(credentials).request(unsigned).payload(p)
				.putProperty(AwsV4HttpSigner.SERVICE_SIGNING_NAME, "s3").putProperty(AwsV4HttpSigner.REGION_NAME, region)
				.putProperty(AwsV4HttpSigner.DOUBLE_URL_ENCODE, false).putProperty(AwsV4HttpSigner.NORMALIZE_PATH, false)
				.putProperty(AwsV4HttpSigner.PAYLOAD_SIGNING_ENABLED, true));

		ExecutableHttpRequest exec = http()
				.prepareRequest(HttpExecuteRequest.builder().request(signed.request()).contentStreamProvider(signed.payload().orElse(null)).build());
		ScheduledFuture<?> abort = timeoutMillis > 0 ? timer().schedule(exec::abort, timeoutMillis, TimeUnit.MILLISECONDS) : null;
		try {
			HttpExecuteResponse response = exec.call();
			Map<String, Object> result = new LinkedHashMap<>();
			result.put("statusCode", response.httpResponse().statusCode());
			result.put("statusText", response.httpResponse().statusText().orElse(""));
			Map<String, String> rh = new LinkedHashMap<>();
			for (Entry<String, List<String>> e: response.httpResponse().headers().entrySet()) {
				rh.put(e.getKey(), String.join(", ", e.getValue()));
			}
			result.put("headers", rh);
			byte[] data = new byte[0];
			Optional<AbortableInputStream> in = response.responseBody();
			if (in.isPresent()) {
				try (InputStream is = in.get()) {
					ByteArrayOutputStream os = new ByteArrayOutputStream();
					byte[] buffer = new byte[65536];
					int len;
					while ((len = is.read(buffer)) != -1) {
						os.write(buffer, 0, len);
					}
					data = os.toByteArray();
				}
			}
			result.put("body", data);
			return result;
		}
		finally {
			if (abort != null) abort.cancel(false);
		}
	}

	/**
	 * presigned URL without the scheme (like aws-cfml)
	 */
	public static String presign(String method, boolean ssl, String host, String path, Map<String, String> query, String region, AwsCredentialsIdentity credentials,
			long expiresSeconds) {
		SdkHttpRequest unsigned = request(method, ssl, host, path, query, null).build();
		SignedRequest signed = AwsV4HttpSigner.create().sign(r -> r.identity(credentials).request(unsigned).payload(null)
				.putProperty(AwsV4HttpSigner.SERVICE_SIGNING_NAME, "s3").putProperty(AwsV4HttpSigner.REGION_NAME, region)
				.putProperty(AwsV4HttpSigner.DOUBLE_URL_ENCODE, false).putProperty(AwsV4HttpSigner.NORMALIZE_PATH, false)
				.putProperty(AwsV4HttpSigner.PAYLOAD_SIGNING_ENABLED, false).putProperty(AwsV4HttpSigner.AUTH_LOCATION, AwsV4FamilyHttpSigner.AuthLocation.QUERY_STRING)
				.putProperty(AwsV4HttpSigner.EXPIRATION_DURATION, Duration.ofSeconds(expiresSeconds)));
		URI uri = signed.request().getUri();
		String str = uri.toString();
		int index = str.indexOf("://");
		return index == -1 ? str : str.substring(index + 3);
	}

	/**
	 * SigV4 signature of a string (used for the POST policy of getFormPostParams)
	 */
	public static String sign(String secretKey, String dateShort, String region, String service, String stringToSign) throws Exception {
		byte[] k = hmac(("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8), dateShort);
		k = hmac(k, region);
		k = hmac(k, service);
		k = hmac(k, "aws4_request");
		byte[] sig = hmac(k, stringToSign);
		StringBuilder sb = new StringBuilder();
		for (byte b: sig) {
			sb.append(Character.forDigit((b >> 4) & 0xf, 16)).append(Character.forDigit(b & 0xf, 16));
		}
		return sb.toString();
	}

	private static byte[] hmac(byte[] key, String data) throws Exception {
		Mac mac = Mac.getInstance("HmacSHA256");
		mac.init(new SecretKeySpec(key, "HmacSHA256"));
		return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
	}
}
