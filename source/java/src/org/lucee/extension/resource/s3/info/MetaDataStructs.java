package org.lucee.extension.resource.s3.info;

import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Date;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;

import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.lucee.extension.resource.s3.S3;

import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;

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
	 * the metadata of an object as SDK v1 read it from the response headers: the headers with typed values (Date for
	 * Last-Modified, Long for Content-Length, ...), the user metadata (x-amz-meta-*) and the values of x-amz-expiration,
	 * x-amz-restore, x-amz-request-charged and x-amz-server-side-encryption-bucket-key-enabled
	 */
	private static final class Parsed {
		final Map<String, Object> raw = new TreeMap<String, Object>(String.CASE_INSENSITIVE_ORDER);
		final Map<String, String> user = new TreeMap<String, String>(String.CASE_INSENSITIVE_ORDER);
		Date expirationTime;
		String expirationTimeRuleId;
		Boolean ongoingRestore;
		Date restoreExpirationTime;
		Boolean bucketKeyEnabled;
		boolean requesterCharged;

		Parsed(HeadObjectResponse omd) {
			Map<String, List<String>> headers = omd.sdkHttpResponse() == null ? null : omd.sdkHttpResponse().headers();
			if (headers == null) return;
			for (Map.Entry<String, List<String>> e: headers.entrySet()) {
				String key = e.getKey();
				List<String> values = e.getValue();
				if (key == null || values == null || values.isEmpty()) continue;
				String value = values.get(values.size() - 1);
				String lc = key.toLowerCase();
				if (lc.startsWith(USER_METADATA_PREFIX)) user.put(key.substring(USER_METADATA_PREFIX.length()), value);
				else if (IGNORED_HEADERS.contains(lc)) continue;
				else if (lc.equals("last-modified")) {
					Date d = parseDate(value);
					if (d != null) raw.put(key, d);
				}
				else if (lc.equals("content-length")) {
					try {
						raw.put(key, Long.parseLong(value.trim()));
					}
					catch (NumberFormatException nfe) {
						throw SdkClientException.create("Unable to parse content length. Header 'Content-Length' has corrupted data" + nfe.getMessage(), nfe);
					}
				}
				else if (lc.equals("etag")) raw.put(key, S3.removeQuotes(value));
				else if (lc.equals("expires")) raw.put("Expires", value);
				else if (lc.equals(EXPIRATION)) {
					Matcher m = EXPIRY_DATE.matcher(value);
					if (m.find()) {
						expirationTime = parseDate(m.group(1));
						Matcher r = RULE_ID.matcher(value);
						if (r.find()) expirationTimeRuleId = r.group(1);
					}
				}
				else if (lc.equals(RESTORE)) {
					Matcher m = ONGOING_REQUEST.matcher(value);
					if (m.find()) {
						ongoingRestore = Boolean.valueOf(Boolean.parseBoolean(m.group(1)));
						Matcher d = EXPIRY_DATE.matcher(value);
						if (d.find()) restoreExpirationTime = parseDate(d.group(1));
					}
				}
				else if (lc.equals(REQUEST_CHARGED)) {
					if ("requester".equals(value)) {
						requesterCharged = true;
						raw.put(REQUEST_CHARGED, "requester");
					}
				}
				else if (lc.equals("x-amz-mp-parts-count")) {
					try {
						raw.put(key, Integer.parseInt(value.trim()));
					}
					catch (NumberFormatException nfe) {
						throw SdkClientException.create("Unable to parse part count. Header x-amz-mp-parts-count has corrupted data" + nfe.getMessage(), nfe);
					}
				}
				else if (lc.equals(BUCKET_KEY_ENABLED)) bucketKeyEnabled = Boolean.valueOf("true".equals(value));
				else raw.put(key, value);
			}
		}
	}

	private static final String USER_METADATA_PREFIX = "x-amz-meta-";
	private static final Set<String> IGNORED_HEADERS = new HashSet<String>(Arrays.asList("date", "server", "x-amz-request-id", "x-amz-id-2", "x-amz-cf-id", "connection"));
	private static final Pattern EXPIRY_DATE = Pattern.compile("expiry-date=\"(.*?)\"");
	private static final Pattern RULE_ID = Pattern.compile("rule-id=\"(.*?)\"");
	private static final Pattern ONGOING_REQUEST = Pattern.compile("ongoing-request=\"(.*?)\"");

	private static Date parseDate(String value) {
		if (value == null) return null;
		try {
			return Date.from(ZonedDateTime.parse(value.trim(), DateTimeFormatter.RFC_1123_DATE_TIME).toInstant());
		}
		catch (Exception e) {
			return null;
		}
	}

	/**
	 * the user metadata (x-amz-meta-*) of the response, the names as received, case insensitive
	 */
	/**
	 * the headers of the response (without the user metadata) with typed values, as SDK v1 provided them
	 */
	public static Map<String, Object> rawMetadata(HeadObjectResponse omd) {
		return new Parsed(omd).raw;
	}

	public static Map<String, String> userMetadata(HeadObjectResponse omd) {
		return new Parsed(omd).user;
	}

	public static void addFlat(Struct data, HeadObjectResponse response) {
		Parsed omd = new Parsed(response);
		Map<String, Object> rmd = omd.raw;
		for (Entry<String, Object> e: rmd.entrySet()) {
			data.setEL(toFlatName(e.getKey()), e.getValue());
		}
		if (omd.expirationTime != null) {
			data.setEL("expirationTime", omd.expirationTime);
			if (omd.expirationTimeRuleId != null) data.setEL("expirationTimeRuleId", omd.expirationTimeRuleId);
		}
		if (omd.ongoingRestore != null) data.setEL("ongoingRestore", omd.ongoingRestore);
		if (omd.restoreExpirationTime != null) data.setEL("restoreExpirationTime", omd.restoreExpirationTime);
		if (omd.bucketKeyEnabled != null) data.setEL("bucketKeyEnabled", omd.bucketKeyEnabled);
		Map<String, String> umd = omd.user;
		Cast cast = CFMLEngineFactory.getInstance().getCastUtil();
		String name;
		for (Entry<String, String> e: umd.entrySet()) {
			name = toFlatName(e.getKey());
			if (!data.containsKey(cast.toKey(name))) data.setEL(name, e.getValue());
		}
	}

	private static String toFlatName(String key) {
		String name = Util.replace(key, "-", "", true);
		if (name.isEmpty()) return name;
		return Character.toLowerCase(name.charAt(0)) + (name.length() > 1 ? name.substring(1) : "");
	}

	public static Struct toMetadata(HeadObjectResponse omd) {
		Struct sct = CFMLEngineFactory.getInstance().getCreationUtil().createStruct();
		for (Entry<String, String> e: new Parsed(omd).user.entrySet()) {
			sct.setEL(e.getKey(), e.getValue());
		}
		return sct;
	}

	public static Struct toHeaders(HeadObjectResponse response) {
		Parsed omd = new Parsed(response);
		Struct sct = CFMLEngineFactory.getInstance().getCreationUtil().createStruct();
		Map<String, Object> rmd = omd.raw;
		for (Entry<String, Object> e: rmd.entrySet()) {
			sct.setEL(e.getKey(), e.getValue());
		}
		for (Entry<String, String> e: omd.user.entrySet()) {
			sct.setEL(USER_METADATA_PREFIX + e.getKey(), e.getValue());
		}
		if (omd.expirationTime != null && !rmd.containsKey(EXPIRATION)) {
			StringBuilder sb = new StringBuilder("expiry-date=\"").append(formatDate(omd.expirationTime)).append('"');
			if (omd.expirationTimeRuleId != null) sb.append(", rule-id=\"").append(omd.expirationTimeRuleId).append('"');
			sct.setEL(EXPIRATION, sb.toString());
		}
		if (omd.ongoingRestore != null && !rmd.containsKey(RESTORE)) {
			StringBuilder sb = new StringBuilder("ongoing-request=\"").append(omd.ongoingRestore.booleanValue()).append('"');
			if (omd.restoreExpirationTime != null) sb.append(", expiry-date=\"").append(formatDate(omd.restoreExpirationTime)).append('"');
			sct.setEL(RESTORE, sb.toString());
		}
		if (omd.bucketKeyEnabled != null && !rmd.containsKey(BUCKET_KEY_ENABLED)) {
			sct.setEL(BUCKET_KEY_ENABLED, omd.bucketKeyEnabled.toString());
		}
		if (omd.requesterCharged && !rmd.containsKey(REQUEST_CHARGED)) {
			sct.setEL(REQUEST_CHARGED, "requester");
		}
		return sct;
	}

	static String formatDate(Date date) {
		return HTTP_DATE.format(date.toInstant());
	}
}
