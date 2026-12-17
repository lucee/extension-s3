package org.lucee.extension.resource.s3;

import java.io.File;
import java.net.URI;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import lucee.commons.io.log.Log;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.LegacyMd5Plugin;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3AsyncClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.S3CrtAsyncClientBuilder;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.transfer.s3.S3TransferManager;
import software.amazon.awssdk.transfer.s3.model.CompletedCopy;
import software.amazon.awssdk.transfer.s3.model.CopyRequest;
import software.amazon.awssdk.transfer.s3.model.DownloadFileRequest;
import software.amazon.awssdk.transfer.s3.model.UploadFileRequest;
import software.amazon.awssdk.transfer.s3.model.UploadRequest;
import software.amazon.awssdk.core.async.AsyncRequestBody;

/**
 * LDEV-7161: parallel multipart transfers with the SDK v2 S3 Transfer Manager for objects larger than a threshold.
 *
 * The transfer manager runs on an asynchronous S3 client of the same configuration (credentials, endpoint, region,
 * path style) as the synchronous client. The CRT based async client is used when the AWS CRT native library can be
 * loaded, otherwise the standard async client (Netty), and when neither can be created the caller keeps the
 * synchronous path.
 *
 * Settings (system property or environment variable, same lookup as the other lucee.s3.* settings):
 * lucee.s3.transferManager (true/false, default true), lucee.s3.transferThreshold (bytes, default 16 MiB),
 * lucee.s3.transferPartSize (bytes, default 8 MiB, at least 5 MiB).
 */
final class S3Transfers {

	static final long DEFAULT_THRESHOLD = 16L * 1024L * 1024L;
	static final long DEFAULT_PART_SIZE = 8L * 1024L * 1024L;
	static final long MIN_PART_SIZE = 5L * 1024L * 1024L;

	private S3Transfers() {
	}

	static boolean enabled() {
		String v = S3Util.getSystemPropOrEnvVar("lucee.s3.transferManager", null);
		if (v == null) return true;
		v = v.trim();
		return !(v.equalsIgnoreCase("false") || v.equals("0") || v.equalsIgnoreCase("no") || v.equalsIgnoreCase("off"));
	}

	static long threshold() {
		return Math.max(1L, toSize(S3Util.getSystemPropOrEnvVar("lucee.s3.transferThreshold", null), DEFAULT_THRESHOLD));
	}

	static long partSize() {
		return Math.max(MIN_PART_SIZE, toSize(S3Util.getSystemPropOrEnvVar("lucee.s3.transferPartSize", null), DEFAULT_PART_SIZE));
	}

	/** a size in bytes, optionally with a suffix kb, mb or gb (decimal) or kib, mib or gib (binary) */
	static long toSize(String str, long defaultValue) {
		if (str == null || str.trim().isEmpty()) return defaultValue;
		String s = str.trim().toLowerCase();
		long factor = 1;
		String[][] suffixes = { { "kib", "1024" }, { "mib", String.valueOf(1024L * 1024L) }, { "gib", String.valueOf(1024L * 1024L * 1024L) },
				{ "kb", "1000" }, { "mb", "1000000" }, { "gb", "1000000000" }, { "k", "1024" }, { "m", String.valueOf(1024L * 1024L) },
				{ "g", String.valueOf(1024L * 1024L * 1024L) } };
		for (String[] sfx: suffixes) {
			if (s.endsWith(sfx[0])) {
				factor = Long.parseLong(sfx[1]);
				s = s.substring(0, s.length() - sfx[0].length()).trim();
				break;
			}
		}
		try {
			long v = Long.parseLong(s);
			return v > 0 ? v * factor : defaultValue;
		}
		catch (NumberFormatException e) {
			try {
				double d = Double.parseDouble(s);
				return d > 0 ? (long) (d * factor) : defaultValue;
			}
			catch (NumberFormatException e2) {
				return defaultValue;
			}
		}
	}

	/** true when the transfer manager should be used for an upload or download of this size */
	static boolean useFor(long size) {
		return enabled() && size > threshold();
	}

	/** the configuration of the async client, taken from the synchronous client of the call */
	static final class Config {
		final AwsCredentialsProvider credentials;
		final String region;
		final boolean regionExplicit;
		final URI endpoint;
		final boolean pathStyle;
		final Log log;
		final long partSize;
		final long threshold;

		Config(AwsCredentialsProvider credentials, String region, boolean regionExplicit, URI endpoint, boolean pathStyle, Log log, long partSize, long threshold) {
			this.credentials = credentials;
			this.region = region;
			this.regionExplicit = regionExplicit;
			this.endpoint = endpoint;
			this.pathStyle = pathStyle;
			this.log = log;
			this.partSize = partSize;
			this.threshold = threshold;
		}

		String key() {
			return System.identityHashCode(credentials) + "|" + region + "|" + regionExplicit + "|" + endpoint + "|" + pathStyle + "|" + partSize + "|" + threshold;
		}
	}

	static final class Holder {
		final String key;
		final S3AsyncClient async;
		final S3TransferManager tm;
		final boolean crt;

		Holder(String key, S3AsyncClient async, S3TransferManager tm, boolean crt) {
			this.key = key;
			this.async = async;
			this.tm = tm;
			this.crt = crt;
		}

		void close() {
			try {
				tm.close();
			}
			catch (RuntimeException e) {
				// ignore
			}
			try {
				async.close();
			}
			catch (RuntimeException e) {
				// ignore
			}
		}
	}

	private static volatile boolean loggedFallback;

	/**
	 * creates the async client and the transfer manager, CRT first. Returns null when no async client can be created.
	 */
	static Holder create(Config c) {
		String key = c.key();
		try {
			S3CrtAsyncClientBuilder b = S3AsyncClient.crtBuilder();
			b.credentialsProvider(c.credentials);
			b.region(Region.of(c.region));
			if (c.endpoint != null) b.endpointOverride(c.endpoint);
			b.forcePathStyle(c.pathStyle);
			if (!c.regionExplicit) b.crossRegionAccessEnabled(true);
			b.minimumPartSizeInBytes(c.partSize);
			b.thresholdInBytes(c.threshold);
			b.requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED);
			b.responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED);
			S3AsyncClient async = b.build();
			// the native library is loaded lazily, make sure it can be loaded before the client is used
			Class<?> crt = Class.forName("software.amazon.awssdk.crt.CRT");
			crt.getMethod("getNativeLibVersion").invoke(null);
			return new Holder(key, async, S3TransferManager.builder().s3Client(async).build(), true);
		}
		catch (Throwable t) {
			logFallback(c.log, "AWS CRT async client is not available, using the standard async client for the S3 Transfer Manager", t);
		}
		try {
			S3AsyncClientBuilder b = S3AsyncClient.builder();
			b.credentialsProvider(c.credentials);
			b.region(Region.of(c.region));
			if (c.endpoint != null) b.endpointOverride(c.endpoint);
			if (!c.regionExplicit) b.crossRegionAccessEnabled(true);
			b.serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(c.pathStyle).build());
			b.multipartEnabled(true);
			b.multipartConfiguration(m -> m.thresholdInBytes(c.threshold).minimumPartSizeInBytes(c.partSize));
			b.requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED);
			b.responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED);
			b.addPlugin(LegacyMd5Plugin.create());
			S3AsyncClient async = b.build();
			return new Holder(key, async, S3TransferManager.builder().s3Client(async).build(), false);
		}
		catch (Throwable t) {
			logFallback(c.log, "no async S3 client can be created, the S3 Transfer Manager is not used", t);
			return null;
		}
	}

	private static void logFallback(Log log, String msg, Throwable t) {
		if (log != null && !loggedFallback) {
			loggedFallback = true;
			log.debug("S3", msg + ": " + t);
		}
	}

	static void uploadFile(Holder h, PutObjectRequest req, File file) {
		await(h.tm.uploadFile(UploadFileRequest.builder().putObjectRequest(req).source(file.toPath()).build()).completionFuture());
	}

	static void uploadBytes(Holder h, PutObjectRequest req, byte[] data) {
		await(h.tm.upload(UploadRequest.builder().putObjectRequest(req).requestBody(AsyncRequestBody.fromBytesUnsafe(data)).build()).completionFuture());
	}

	static void downloadFile(Holder h, GetObjectRequest req, File target) {
		await(h.tm.downloadFile(DownloadFileRequest.builder().getObjectRequest(req).destination(target.toPath()).build()).completionFuture());
	}

	static CompletedCopy copy(Holder h, CopyObjectRequest req) {
		return await(h.tm.copy(CopyRequest.builder().copyObjectRequest(req).build()).completionFuture());
	}

	/** waits for the transfer and rethrows the cause, so the caller sees the same exceptions as with the synchronous client */
	private static <T> T await(java.util.concurrent.CompletableFuture<T> f) {
		try {
			return f.get();
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			f.cancel(true);
			throw SdkException.builder().message("the transfer was interrupted").cause(e).build();
		}
		catch (ExecutionException e) {
			Throwable c = e.getCause();
			while ((c instanceof CompletionException) && c.getCause() != null) c = c.getCause();
			if (c instanceof RuntimeException) throw AmazonS3Client.normalize((RuntimeException) c);
			if (c instanceof Error) throw (Error) c;
			throw SdkException.builder().message(c == null ? e.getMessage() : c.getMessage()).cause(c == null ? e : c).build();
		}
	}

}
