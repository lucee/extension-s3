package org.lucee.extension.resource.s3.model;

import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Metadata of an object: the user metadata (x-amz-meta-*) and the other headers (raw metadata). Header names are
 * case insensitive. Built from the HTTP response headers the same way 2.x (AWS SDK v1) did, so s3GetMetaData()
 * keeps returning the same keys and value types.
 */
public class ObjectMetadata {

	private static final Set<String> IGNORED_HEADERS = new HashSet<String>();
	private static final Pattern EXPIRY_DATE = Pattern.compile("expiry-date=\"(.*?)\"");
	private static final Pattern RULE_ID = Pattern.compile("rule-id=\"(.*?)\"");
	private static final Pattern ONGOING_REQUEST = Pattern.compile("ongoing-request=\"(.*?)\"");

	static {
		IGNORED_HEADERS.add(Headers.DATE.toLowerCase());
		IGNORED_HEADERS.add(Headers.SERVER.toLowerCase());
		IGNORED_HEADERS.add(Headers.REQUEST_ID.toLowerCase());
		IGNORED_HEADERS.add(Headers.EXTENDED_REQUEST_ID.toLowerCase());
		IGNORED_HEADERS.add(Headers.CLOUD_FRONT_ID.toLowerCase());
		IGNORED_HEADERS.add(Headers.CONNECTION.toLowerCase());
	}

	private Map<String, String> userMetadata = new TreeMap<String, String>(String.CASE_INSENSITIVE_ORDER);
	private Map<String, Object> metadata = new TreeMap<String, Object>(String.CASE_INSENSITIVE_ORDER);

	private Date httpExpiresDate;
	private Date expirationTime;
	private String expirationTimeRuleId;
	private Boolean ongoingRestore;
	private Date restoreExpirationTime;
	private Boolean bucketKeyEnabled;

	public ObjectMetadata() {
	}

	/**
	 * metadata from the headers of a response (HEAD or GET object)
	 */
	public static ObjectMetadata fromHeaders(Map<String, List<String>> headers) {
		ObjectMetadata md = new ObjectMetadata();
		if (headers == null) return md;
		for (Map.Entry<String, List<String>> e: headers.entrySet()) {
			String key = e.getKey();
			List<String> values = e.getValue();
			if (key == null || values == null || values.isEmpty()) continue;
			// as with the Apache HttpClient of SDK v1, the last value of a header wins
			String value = values.get(values.size() - 1);
			String lc = key.toLowerCase();
			if (lc.startsWith(Headers.S3_USER_METADATA_PREFIX)) {
				md.addUserMetadata(key.substring(Headers.S3_USER_METADATA_PREFIX.length()), value);
			}
			else if (IGNORED_HEADERS.contains(lc)) {
				// ignore
			}
			else if (lc.equals("last-modified")) {
				Date d = parseRfc822Date(value);
				if (d != null) md.setHeader(key, d);
			}
			else if (lc.equals("content-length")) {
				try {
					md.setHeader(key, Long.parseLong(value.trim()));
				}
				catch (NumberFormatException nfe) {
					throw new SdkClientException("Unable to parse content length. Header 'Content-Length' has corrupted data" + nfe.getMessage(), nfe);
				}
			}
			else if (lc.equals("etag")) {
				md.setHeader(key, removeQuotes(value));
			}
			else if (lc.equals("expires")) {
				md.setHeader(Headers.EXPIRES, value);
				Date d = parseRfc822Date(value);
				if (d != null) md.setHttpExpiresDate(d);
			}
			else if (lc.equals(Headers.EXPIRATION)) {
				Matcher m = EXPIRY_DATE.matcher(value);
				if (m.find()) {
					md.setExpirationTime(parseRfc822Date(m.group(1)));
					Matcher r = RULE_ID.matcher(value);
					if (r.find()) md.setExpirationTimeRuleId(r.group(1));
				}
			}
			else if (lc.equals(Headers.RESTORE)) {
				Matcher m = ONGOING_REQUEST.matcher(value);
				if (m.find()) {
					md.setOngoingRestore(Boolean.parseBoolean(m.group(1)));
					Matcher d = EXPIRY_DATE.matcher(value);
					if (d.find()) md.setRestoreExpirationTime(parseRfc822Date(d.group(1)));
				}
			}
			else if (lc.equals(Headers.REQUESTER_CHARGED_HEADER)) {
				md.setRequesterCharged("requester".equals(value));
			}
			else if (lc.equals(Headers.S3_PARTS_COUNT)) {
				try {
					md.setHeader(key, Integer.parseInt(value.trim()));
				}
				catch (NumberFormatException nfe) {
					throw new SdkClientException("Unable to parse part count. Header x-amz-mp-parts-count has corrupted data" + nfe.getMessage(), nfe);
				}
			}
			else if (lc.equals(Headers.SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED)) {
				md.setBucketKeyEnabled("true".equals(value));
			}
			else {
				md.setHeader(key, value);
			}
		}
		return md;
	}

	public static Date parseRfc822Date(String value) {
		if (value == null) return null;
		try {
			return Date.from(ZonedDateTime.parse(value.trim(), DateTimeFormatter.RFC_1123_DATE_TIME).toInstant());
		}
		catch (Exception e) {
			return null;
		}
	}

	public static String removeQuotes(String s) {
		if (s == null) return null;
		s = s.trim();
		if (s.startsWith("\"")) s = s.substring(1);
		if (s.endsWith("\"")) s = s.substring(0, s.length() - 1);
		return s;
	}

	public Map<String, String> getUserMetadata() {
		return userMetadata;
	}

	public void setUserMetadata(Map<String, String> userMetadata) {
		this.userMetadata = new TreeMap<String, String>(String.CASE_INSENSITIVE_ORDER);
		if (userMetadata != null) this.userMetadata.putAll(userMetadata);
	}

	public void addUserMetadata(String key, String value) {
		this.userMetadata.put(key, value);
	}

	public String getUserMetaDataOf(String key) {
		return userMetadata == null ? null : userMetadata.get(key);
	}

	public void setHeader(String key, Object value) {
		metadata.put(key, value);
	}

	public Map<String, Object> getRawMetadata() {
		Map<String, Object> copy = new TreeMap<String, Object>(String.CASE_INSENSITIVE_ORDER);
		copy.putAll(metadata);
		return Collections.unmodifiableMap(copy);
	}

	public Object getRawMetadataValue(String key) {
		return metadata.get(key);
	}

	public Date getLastModified() {
		Date d = (Date) metadata.get(Headers.LAST_MODIFIED);
		return d == null ? null : new Date(d.getTime());
	}

	public void setLastModified(Date lastModified) {
		metadata.put(Headers.LAST_MODIFIED, lastModified);
	}

	public long getContentLength() {
		Object o = metadata.get(Headers.CONTENT_LENGTH);
		if (o instanceof Number) return ((Number) o).longValue();
		return 0;
	}

	/** null if the length was not set */
	public Long getContentLengthOrNull() {
		Object o = metadata.get(Headers.CONTENT_LENGTH);
		if (o instanceof Number) return ((Number) o).longValue();
		return null;
	}

	public void setContentLength(long contentLength) {
		metadata.put(Headers.CONTENT_LENGTH, contentLength);
	}

	public String getContentType() {
		return (String) metadata.get(Headers.CONTENT_TYPE);
	}

	public void setContentType(String contentType) {
		metadata.put(Headers.CONTENT_TYPE, contentType);
	}

	public String getContentLanguage() {
		return (String) metadata.get(Headers.CONTENT_LANGUAGE);
	}

	public void setContentLanguage(String contentLanguage) {
		metadata.put(Headers.CONTENT_LANGUAGE, contentLanguage);
	}

	public String getContentEncoding() {
		return (String) metadata.get(Headers.CONTENT_ENCODING);
	}

	public void setContentEncoding(String encoding) {
		metadata.put(Headers.CONTENT_ENCODING, encoding);
	}

	public String getCacheControl() {
		return (String) metadata.get(Headers.CACHE_CONTROL);
	}

	public void setCacheControl(String cacheControl) {
		metadata.put(Headers.CACHE_CONTROL, cacheControl);
	}

	public String getContentMD5() {
		return (String) metadata.get(Headers.CONTENT_MD5);
	}

	public void setContentMD5(String md5Base64) {
		if (md5Base64 == null) metadata.remove(Headers.CONTENT_MD5);
		else metadata.put(Headers.CONTENT_MD5, md5Base64);
	}

	public String getContentDisposition() {
		return (String) metadata.get(Headers.CONTENT_DISPOSITION);
	}

	public void setContentDisposition(String disposition) {
		metadata.put(Headers.CONTENT_DISPOSITION, disposition);
	}

	public String getETag() {
		return (String) metadata.get(Headers.ETAG);
	}

	public String getVersionId() {
		return (String) metadata.get(Headers.S3_VERSION_ID);
	}

	public String getSSEAlgorithm() {
		return (String) metadata.get(Headers.SERVER_SIDE_ENCRYPTION);
	}

	public void setSSEAlgorithm(String algorithm) {
		metadata.put(Headers.SERVER_SIDE_ENCRYPTION, algorithm);
	}

	public String getSSEAwsKmsKeyId() {
		return (String) metadata.get(Headers.SERVER_SIDE_ENCRYPTION_AWS_KMS_KEYID);
	}

	public String getStorageClass() {
		Object sc = metadata.get(Headers.STORAGE_CLASS);
		return sc == null ? null : sc.toString();
	}

	public Date getHttpExpiresDate() {
		return httpExpiresDate == null ? null : new Date(httpExpiresDate.getTime());
	}

	public void setHttpExpiresDate(Date httpExpiresDate) {
		this.httpExpiresDate = httpExpiresDate;
	}

	public Date getExpirationTime() {
		return expirationTime;
	}

	public void setExpirationTime(Date expirationTime) {
		this.expirationTime = expirationTime;
	}

	public String getExpirationTimeRuleId() {
		return expirationTimeRuleId;
	}

	public void setExpirationTimeRuleId(String expirationTimeRuleId) {
		this.expirationTimeRuleId = expirationTimeRuleId;
	}

	public Boolean getOngoingRestore() {
		return ongoingRestore;
	}

	public void setOngoingRestore(boolean ongoingRestore) {
		this.ongoingRestore = Boolean.valueOf(ongoingRestore);
	}

	public Date getRestoreExpirationTime() {
		return restoreExpirationTime;
	}

	public void setRestoreExpirationTime(Date restoreExpirationTime) {
		this.restoreExpirationTime = restoreExpirationTime;
	}

	public Boolean getBucketKeyEnabled() {
		return bucketKeyEnabled;
	}

	public void setBucketKeyEnabled(Boolean bucketKeyEnabled) {
		this.bucketKeyEnabled = bucketKeyEnabled;
	}

	public boolean isRequesterCharged() {
		return metadata.get(Headers.REQUESTER_CHARGED_HEADER) != null;
	}

	public void setRequesterCharged(boolean isRequesterCharged) {
		if (isRequesterCharged) metadata.put(Headers.REQUESTER_CHARGED_HEADER, "requester");
	}

	public ObjectMetadata clone() {
		ObjectMetadata c = new ObjectMetadata();
		c.userMetadata.putAll(userMetadata);
		c.metadata.putAll(metadata);
		c.httpExpiresDate = httpExpiresDate;
		c.expirationTime = expirationTime;
		c.expirationTimeRuleId = expirationTimeRuleId;
		c.ongoingRestore = ongoingRestore;
		c.restoreExpirationTime = restoreExpirationTime;
		c.bucketKeyEnabled = bucketKeyEnabled;
		return c;
	}
}
