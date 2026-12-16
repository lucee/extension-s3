package org.lucee.extension.resource.s3.info;

import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Date;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;

import org.lucee.extension.resource.s3.model.Headers;
import org.lucee.extension.resource.s3.model.ObjectMetadata;

import lucee.loader.engine.CFMLEngineFactory;
import lucee.loader.util.Util;
import lucee.runtime.type.Struct;
import lucee.runtime.util.Cast;

/**
 * Builds the "metadata" and "headers" sub structs of the result of s3GetMetaData(), they keep the names
 * exactly as they are stored on the server (the flat top level keys are changed for historical reasons).
 */
public final class MetaDataStructs {

	// the date format S3 uses in the x-amz-expiration and x-amz-restore headers (RFC 1123, two digit day)
	private static final DateTimeFormatter HTTP_DATE = DateTimeFormatter.ofPattern("EEE, dd MMM yyyy HH:mm:ss 'GMT'", Locale.US).withZone(ZoneOffset.UTC);

	private static final String EXPIRATION = "x-amz-expiration";
	private static final String RESTORE = "x-amz-restore";
	private static final String BUCKET_KEY_ENABLED = "x-amz-server-side-encryption-bucket-key-enabled";
	private static final String REQUEST_CHARGED = "x-amz-request-charged";

	private MetaDataStructs() {
	}

	/**
	 * adds the flat top level keys of s3GetMetaData(): the response headers and the user metadata with
	 * the dashes removed and the first letter in lower case. A user metadata entry never replaces a key
	 * that is already in the struct. Also adds the typed keys of the headers the AWS SDK parses
	 * (expirationTime, expirationTimeRuleId, ongoingRestore, restoreExpirationTime, bucketKeyEnabled),
	 * only if the server sent them.
	 */
	public static void addFlat(Struct data, ObjectMetadata omd) {
		// raw
		Map<String, Object> rmd = omd.getRawMetadata();
		if (rmd != null) {
			for (Entry<String, Object> e: rmd.entrySet()) {
				data.setEL(toFlatName(e.getKey()), e.getValue());
			}
		}

		// typed values of the headers the SDK does not keep as raw headers
		if (omd.getExpirationTime() != null) {
			data.setEL("expirationTime", omd.getExpirationTime());
			if (omd.getExpirationTimeRuleId() != null) data.setEL("expirationTimeRuleId", omd.getExpirationTimeRuleId());
		}
		if (omd.getOngoingRestore() != null) data.setEL("ongoingRestore", omd.getOngoingRestore());
		if (omd.getRestoreExpirationTime() != null) data.setEL("restoreExpirationTime", omd.getRestoreExpirationTime());
		if (omd.getBucketKeyEnabled() != null) data.setEL("bucketKeyEnabled", omd.getBucketKeyEnabled());

		// user
		Map<String, String> umd = omd.getUserMetadata();
		if (umd != null) {
			Cast cast = CFMLEngineFactory.getInstance().getCastUtil();
			String name;
			for (Entry<String, String> e: umd.entrySet()) {
				name = toFlatName(e.getKey());
				// a user metadata entry must not replace one of the fields of the extension (size, owner, exists, ...)
				if (!data.containsKey(cast.toKey(name))) data.setEL(name, e.getValue());
			}
		}
	}

	private static String toFlatName(String key) {
		String name = Util.replace(key, "-", "", true);
		if (name.isEmpty()) return name;
		return Character.toLowerCase(name.charAt(0)) + (name.length() > 1 ? name.substring(1) : "");
	}

	/**
	 * the user metadata (x-amz-meta-*) with the original names, without the x-amz-meta- prefix
	 */
	public static Struct toMetadata(ObjectMetadata omd) {
		Struct sct = CFMLEngineFactory.getInstance().getCreationUtil().createStruct();
		Map<String, String> umd = omd.getUserMetadata();
		if (umd != null) {
			Iterator<Entry<String, String>> it = umd.entrySet().iterator();
			Entry<String, String> e;
			while (it.hasNext()) {
				e = it.next();
				sct.setEL(e.getKey(), e.getValue());
			}
		}
		return sct;
	}

	/**
	 * all headers of the response with their original names, including the user metadata with the
	 * x-amz-meta- prefix
	 */
	public static Struct toHeaders(ObjectMetadata omd) {
		Struct sct = CFMLEngineFactory.getInstance().getCreationUtil().createStruct();
		Map<String, Object> rmd = omd.getRawMetadata();
		if (rmd != null) {
			Iterator<Entry<String, Object>> it = rmd.entrySet().iterator();
			Entry<String, Object> e;
			while (it.hasNext()) {
				e = it.next();
				sct.setEL(e.getKey(), e.getValue());
			}
		}
		Map<String, String> umd = omd.getUserMetadata();
		if (umd != null) {
			Iterator<Entry<String, String>> it = umd.entrySet().iterator();
			Entry<String, String> e;
			while (it.hasNext()) {
				e = it.next();
				sct.setEL(Headers.S3_USER_METADATA_PREFIX + e.getKey(), e.getValue());
			}
		}

		// the AWS SDK parses these headers into typed fields and does not keep them as raw headers,
		// so they are rebuilt in the format S3 sends them
		if (omd.getExpirationTime() != null && (rmd == null || !rmd.containsKey(EXPIRATION))) {
			StringBuilder sb = new StringBuilder("expiry-date=\"").append(formatDate(omd.getExpirationTime())).append('"');
			if (omd.getExpirationTimeRuleId() != null) sb.append(", rule-id=\"").append(omd.getExpirationTimeRuleId()).append('"');
			sct.setEL(EXPIRATION, sb.toString());
		}
		if (omd.getOngoingRestore() != null && (rmd == null || !rmd.containsKey(RESTORE))) {
			StringBuilder sb = new StringBuilder("ongoing-request=\"").append(omd.getOngoingRestore().booleanValue()).append('"');
			if (omd.getRestoreExpirationTime() != null) sb.append(", expiry-date=\"").append(formatDate(omd.getRestoreExpirationTime())).append('"');
			sct.setEL(RESTORE, sb.toString());
		}
		if (omd.getBucketKeyEnabled() != null && (rmd == null || !rmd.containsKey(BUCKET_KEY_ENABLED))) {
			sct.setEL(BUCKET_KEY_ENABLED, omd.getBucketKeyEnabled().toString());
		}
		if (omd.isRequesterCharged() && (rmd == null || !rmd.containsKey(REQUEST_CHARGED))) {
			sct.setEL(REQUEST_CHARGED, "requester");
		}
		return sct;
	}

	static String formatDate(Date date) {
		return HTTP_DATE.format(date.toInstant());
	}
}
