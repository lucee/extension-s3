package org.lucee.extension.resource.s3;

import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.TimeZone;
import java.util.TreeMap;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.lucee.extension.resource.s3.model.AWSCredentials;
import org.lucee.extension.resource.s3.model.AWSSessionCredentials;
import org.lucee.extension.resource.s3.model.CannedAccessControlList;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.loader.util.Util;
import lucee.runtime.type.Array;
import lucee.runtime.type.Collection.Key;
import lucee.runtime.type.Struct;
import lucee.runtime.util.Cast;
import lucee.runtime.util.Decision;

/**
 * LDEV-7142: POST policy (browser form upload) for S3, signed with AWS Signature Version 4.
 * 
 * The arguments are validated by {@link #parse}, before any request; {@link #sign} builds the policy
 * document and the form fields for the bucket, region and credentials of the call.
 */
public final class S3PostPolicy {

	public static final long MAX_LIFETIME = 7L * 24L * 60L * 60L * 1000L;
	public static final long DEFAULT_LIFETIME = 60L * 60L * 1000L;
	public static final String ALGORITHM = "AWS4-HMAC-SHA256";
	private static final String FILENAME = "${filename}";
	private static final String[] CONDITIONS = new String[] { "acl", "contentType", "contentLengthRange", "metadata", "storageClass", "successActionStatus",
			"successActionRedirect" };

	private final String key; // exact key or null
	private final String keyPrefix; // prefix or null
	private final Date expiration;
	// conditions (JSON) in the order of the table of the documentation
	private final List<String> conditions = new ArrayList<String>();
	// form fields with a fixed value, without key and the signature fields
	private final Map<String, String> fields = new LinkedHashMap<String, String>();

	private S3PostPolicy(String key, String keyPrefix, Date expiration) {
		this.key = key;
		this.keyPrefix = keyPrefix;
		this.expiration = expiration;
	}

	/**
	 * validates the arguments (no request)
	 * 
	 * @param now current time in ms
	 */
	public static S3PostPolicy parse(String objectName, String keyPrefix, Date expire, Struct conditions, long now) throws S3Exception {
		objectName = stripLeadingSlash(objectName);
		keyPrefix = stripLeadingSlash(keyPrefix);
		if (objectName != null && keyPrefix != null) throw new S3Exception("the arguments objectName and keyPrefix can not be used together");
		if (objectName == null && keyPrefix == null) throw new S3Exception("one of the arguments objectName or keyPrefix is required");
		if (objectName != null && objectName.indexOf(FILENAME) != -1)
			throw new S3Exception("the objectName can not contain [" + FILENAME + "], use the argument keyPrefix to let the browser set the file name");

		Date expiration = expire == null ? new Date(now + DEFAULT_LIFETIME) : expire;
		if (expiration.getTime() <= now) throw new S3Exception("the expire date [" + iso(expiration) + "] must be in the future");
		if (expiration.getTime() > now + MAX_LIFETIME) throw new S3Exception("the expire date [" + iso(expiration) + "] is more than 7 days in the future");

		S3PostPolicy pp = new S3PostPolicy(objectName, keyPrefix, expiration);
		if (conditions != null && conditions.size() > 0) pp.parseConditions(conditions);
		return pp;
	}

	private void parseConditions(Struct sct) throws S3Exception {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		Decision dec = eng.getDecisionUtil();

		// unknown keys
		Iterator<Key> it = sct.keyIterator();
		while (it.hasNext()) {
			String k = it.next().getString();
			if (find(k) == null) throw new S3Exception("invalid condition [" + k + "], valid conditions are [" + String.join(", ", CONDITIONS) + "]");
		}

		// acl
		Object v = get(sct, "acl");
		if (v != null) {
			if (!dec.isSimpleValue(v)) throw new S3Exception("the condition acl must be a canned ACL (a string), grants (an array) are not possible in a POST policy");
			Object acl = AccessControlListUtil.toAccessControlList(v);
			if (!(acl instanceof CannedAccessControlList)) throw new S3Exception("the condition acl must be a canned ACL");
			String str = acl.toString();
			conditions.add(exact("acl", str));
			fields.put("acl", str);
		}

		// Content-Type
		v = get(sct, "contentType");
		if (v != null) {
			String prefix = startsWith(cast, dec, "contentType", v);
			if (prefix != null) conditions.add(startsWithCondition("Content-Type", prefix));
			else {
				String str = simple(cast, dec, "contentType", v);
				conditions.add(exact("Content-Type", str));
				fields.put("Content-Type", str);
			}
		}

		// content-length-range
		v = get(sct, "contentLengthRange");
		if (v != null) {
			Array arr = dec.isArray(v) ? cast.toArray(v, null) : null;
			if (arr == null || arr.size() != 2) throw new S3Exception("the condition contentLengthRange must be an array with 2 numbers [min, max] (bytes)");
			long min = toLength(cast, dec, arr.get(1, null));
			long max = toLength(cast, dec, arr.get(2, null));
			if (min > max) throw new S3Exception("invalid contentLengthRange [" + min + ", " + max + "], min is bigger than max");
			conditions.add("[\"content-length-range\"," + min + "," + max + "]");
		}

		// metadata
		v = get(sct, "metadata");
		if (v != null) {
			Struct md = dec.isStruct(v) ? cast.toStruct(v, null) : null;
			if (md == null) throw new S3Exception("the condition metadata must be a struct (name: value)");
			// sorted, so the policy is the same for the same input
			Map<String, Object> sorted = new TreeMap<String, Object>();
			Iterator<Entry<Key, Object>> eit = md.entryIterator();
			while (eit.hasNext()) {
				Entry<Key, Object> e = eit.next();
				String name = toMetaName(e.getKey().getString());
				if (sorted.put(name, e.getValue()) != null) throw new S3Exception("the metadata name [" + name + "] is defined twice");
			}
			for (Entry<String, Object> e: sorted.entrySet()) {
				String field = "x-amz-meta-" + e.getKey();
				Object val = e.getValue();
				String prefix = val == null ? null : startsWith(cast, dec, "metadata [" + e.getKey() + "]", val);
				if (prefix != null) conditions.add(startsWithCondition(field, prefix));
				else {
					String str = val == null ? "" : simple(cast, dec, "metadata [" + e.getKey() + "]", val);
					conditions.add(exact(field, str));
					fields.put(field, str);
				}
			}
		}

		// storage class
		v = get(sct, "storageClass");
		if (v != null) {
			String str = simple(cast, dec, "storageClass", v).trim();
			conditions.add(exact("x-amz-storage-class", str));
			fields.put("x-amz-storage-class", str);
		}

		// success_action_status
		v = get(sct, "successActionStatus");
		if (v != null) {
			int status = dec.isNumber(v) ? cast.toIntValue(v, 0) : 0;
			if (status != 200 && status != 201 && status != 204) throw new S3Exception("invalid successActionStatus [" + v + "], valid values are [200, 201, 204]");
			conditions.add(exact("success_action_status", Integer.toString(status)));
			fields.put("success_action_status", Integer.toString(status));
		}

		// success_action_redirect
		v = get(sct, "successActionRedirect");
		if (v != null) {
			String str = simple(cast, dec, "successActionRedirect", v).trim();
			if (!isAbsoluteHttpURL(str)) throw new S3Exception("invalid successActionRedirect [" + str + "], it must be an absolute http or https URL");
			conditions.add(exact("success_action_redirect", str));
			fields.put("success_action_redirect", str);
		}
	}

	/**
	 * the policy and the form fields
	 * 
	 * @param bucket the bucket on S3 (mapped)
	 * @param region region of the credential scope
	 * @param url the form action
	 * @return struct {url, fields, expiration}
	 */
	public Struct sign(String bucket, String region, String url, AWSCredentials credentials, long now) throws S3Exception {
		String accessKeyId = credentials == null ? null : credentials.getAWSAccessKeyId();
		String secret = credentials == null ? null : credentials.getAWSSecretKey();
		if (Util.isEmpty(accessKeyId, true) || Util.isEmpty(secret, true)) throw new S3Exception("no credentials to sign the POST policy");
		String token = credentials instanceof AWSSessionCredentials ? ((AWSSessionCredentials) credentials).getSessionToken() : null;
		if (Util.isEmpty(token, true)) token = null;

		Date date = new Date(now);
		String day = format("yyyyMMdd", date);
		String amzDate = format("yyyyMMdd'T'HHmmss'Z'", date);
		String credential = accessKeyId + "/" + day + "/" + region + "/s3/aws4_request";
		String keyField = key != null ? key : keyPrefix + FILENAME;

		StringBuilder json = new StringBuilder();
		json.append("{\"expiration\":").append(quote(iso(expiration))).append(",\"conditions\":[");
		json.append(exact("bucket", bucket));
		json.append(',').append(key != null ? exact("key", key) : startsWithCondition("key", keyPrefix));
		for (String c: conditions) {
			json.append(',').append(c);
		}
		json.append(',').append(exact("x-amz-algorithm", ALGORITHM));
		json.append(',').append(exact("x-amz-credential", credential));
		json.append(',').append(exact("x-amz-date", amzDate));
		if (token != null) json.append(',').append(exact("x-amz-security-token", token));
		json.append("]}");

		String policy = Base64.getEncoder().encodeToString(json.toString().getBytes(StandardCharsets.UTF_8));
		String signature = hex(hmac(signingKey(secret, day, region), policy));

		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Struct sctFields = eng.getCreationUtil().createStruct(Struct.TYPE_LINKED);
		// S3 needs key first, the page adds file as the last form element
		sctFields.setEL("key", keyField);
		for (Entry<String, String> e: fields.entrySet()) {
			sctFields.setEL(e.getKey(), e.getValue());
		}
		sctFields.setEL("policy", policy);
		sctFields.setEL("x-amz-algorithm", ALGORITHM);
		sctFields.setEL("x-amz-credential", credential);
		sctFields.setEL("x-amz-date", amzDate);
		sctFields.setEL("x-amz-signature", signature);
		if (token != null) sctFields.setEL("x-amz-security-token", token);

		Struct result = eng.getCreationUtil().createStruct(Struct.TYPE_LINKED);
		result.setEL("url", url);
		result.setEL("fields", sctFields);
		result.setEL("expiration", eng.getCreationUtil().createDateTime(expiration.getTime()));
		return result;
	}

	/** the key (or prefix) for a log entry */
	public String describeKey() {
		return key != null ? key : keyPrefix + FILENAME;
	}

	// ---- helpers

	private static String find(String name) {
		for (String c: CONDITIONS) {
			if (c.equalsIgnoreCase(name)) return c;
		}
		return null;
	}

	private static Object get(Struct sct, String name) {
		Object v = sct.get(name, null);
		if (v instanceof CharSequence && Util.isEmpty(v.toString(), true)) return null;
		return v;
	}

	private static String stripLeadingSlash(String str) {
		if (Util.isEmpty(str, true)) return null;
		int i = 0;
		while (i < str.length() && str.charAt(i) == '/')
			i++;
		str = str.substring(i);
		return str.isEmpty() ? null : str;
	}

	private static String simple(Cast cast, Decision dec, String name, Object v) throws S3Exception {
		if (!dec.isSimpleValue(v)) throw new S3Exception("the condition " + name + " must be a string or a struct {startsWith: \"...\"}");
		return cast.toString(v, "");
	}

	/** the prefix of a struct {startsWith: "..."}, null if the value is not a struct */
	private static String startsWith(Cast cast, Decision dec, String name, Object v) throws S3Exception {
		if (!dec.isStruct(v)) return null;
		Struct sct = cast.toStruct(v, null);
		if (sct == null) return null;
		Object p = sct.get("startsWith", null);
		if (p == null || sct.size() != 1 || !dec.isSimpleValue(p)) throw new S3Exception("the condition " + name + " must be a string or a struct {startsWith: \"...\"}");
		return cast.toString(p, "");
	}

	private static long toLength(Cast cast, Decision dec, Object v) throws S3Exception {
		if (v == null || !dec.isNumber(v)) throw new S3Exception("the condition contentLengthRange must be an array with 2 numbers [min, max] (bytes)");
		double d = cast.toDoubleValue(v, -1);
		if (d < 0 || d != Math.floor(d)) throw new S3Exception("invalid contentLengthRange value [" + v + "], it must be a whole number of 0 or more");
		return (long) d;
	}

	static String toMetaName(String name) throws S3Exception {
		String n = name.trim().toLowerCase(Locale.ROOT);
		if (n.startsWith("x-amz-meta-")) n = n.substring(11);
		if (n.isEmpty()) throw new S3Exception("invalid metadata name [" + name + "]");
		for (int i = 0; i < n.length(); i++) {
			char c = n.charAt(i);
			if (c > 126 || c < 33) throw new S3Exception("invalid metadata name [" + name + "], only ASCII characters without spaces are allowed");
			if ("()<>@,;:\\\"/[]?={}".indexOf(c) != -1) throw new S3Exception("invalid metadata name [" + name + "], the character [" + c + "] is not allowed");
		}
		return n;
	}

	private static boolean isAbsoluteHttpURL(String str) {
		try {
			java.net.URI uri = new java.net.URI(str);
			String scheme = uri.getScheme();
			return uri.isAbsolute() && ("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme)) && !Util.isEmpty(uri.getHost(), true);
		}
		catch (Exception e) {
			return false;
		}
	}

	private static String exact(String name, String value) {
		return "{" + quote(name) + ":" + quote(value) + "}";
	}

	private static String startsWithCondition(String name, String prefix) {
		return "[\"starts-with\"," + quote("$" + name) + "," + quote(prefix) + "]";
	}

	/** JSON string with escaping of quotes, backslash and control characters */
	static String quote(String str) {
		StringBuilder sb = new StringBuilder(str.length() + 2).append('"');
		for (int i = 0; i < str.length(); i++) {
			char c = str.charAt(i);
			switch (c) {
			case '"':
				sb.append("\\\"");
				break;
			case '\\':
				sb.append("\\\\");
				break;
			case '\n':
				sb.append("\\n");
				break;
			case '\r':
				sb.append("\\r");
				break;
			case '\t':
				sb.append("\\t");
				break;
			case '\b':
				sb.append("\\b");
				break;
			case '\f':
				sb.append("\\f");
				break;
			default:
				if (c < 0x20 || c == 0x2028 || c == 0x2029) sb.append(String.format("\\u%04x", (int) c));
				else sb.append(c);
			}
		}
		return sb.append('"').toString();
	}

	static String iso(Date date) {
		return format("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", date);
	}

	private static String format(String pattern, Date date) {
		SimpleDateFormat sdf = new SimpleDateFormat(pattern, Locale.ROOT);
		sdf.setTimeZone(TimeZone.getTimeZone("UTC"));
		return sdf.format(date);
	}

	private static byte[] signingKey(String secret, String day, String region) throws S3Exception {
		byte[] k = hmac(("AWS4" + secret).getBytes(StandardCharsets.UTF_8), day);
		k = hmac(k, region);
		k = hmac(k, "s3");
		return hmac(k, "aws4_request");
	}

	private static byte[] hmac(byte[] key, String data) throws S3Exception {
		try {
			Mac mac = Mac.getInstance("HmacSHA256");
			mac.init(new SecretKeySpec(key, "HmacSHA256"));
			return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
		}
		catch (Exception e) {
			// never add the key to the message
			throw new S3Exception("failed to sign the POST policy: " + e.getClass().getName());
		}
	}

	private static String hex(byte[] bytes) {
		StringBuilder sb = new StringBuilder(bytes.length * 2);
		for (byte b: bytes) {
			sb.append(Character.forDigit((b >> 4) & 0xF, 16)).append(Character.forDigit(b & 0xF, 16));
		}
		return sb.toString();
	}
}
