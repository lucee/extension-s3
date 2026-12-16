package org.lucee.extension.resource.s3;

import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

import org.lucee.extension.resource.s3.info.MetaDataStructs;

import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.MetadataDirective;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;


/**
 * Optional properties for an object that is written or copied: user metadata, the standard HTTP
 * headers that are stored with an object and the storage class. Everything that is not set (null)
 * is left to the default behaviour of the operation.
 */
public final class ObjectOptions {

	private static final String META_PREFIX = "x-amz-meta-";
	private static final String KMS_KEY_HEADER = "x-amz-server-side-encryption-aws-kms-key-id";

	private Map<String, String> userMetadata;
	private String contentType;
	private String cacheControl;
	private String contentDisposition;
	private String contentEncoding;
	private String contentLanguage;
	private Date expires;
	private String storageClass;
	/** version of the source object of a copy, null for the latest */
	private String sourceVersionId;

	/**
	 * @param metadata user metadata, null if not defined. An empty map is a valid definition (it removes
	 *            the user metadata of the source when copying).
	 */
	public void setUserMetadata(Map<String, String> metadata) {
		if (metadata == null) {
			this.userMetadata = null;
			return;
		}
		Map<String, String> map = new LinkedHashMap<String, String>();
		for (Map.Entry<String, String> e: metadata.entrySet()) {
			String key = e.getKey() == null ? "" : e.getKey().trim();
			if (key.toLowerCase().startsWith(META_PREFIX)) key = key.substring(META_PREFIX.length());
			if (key.length() == 0) throw new IllegalArgumentException("a metadata key cannot be empty");
			if (e.getValue() == null) throw new IllegalArgumentException("the value of the metadata key [" + key + "] cannot be null");
			map.put(key, e.getValue());
		}
		this.userMetadata = map;
	}

	public Map<String, String> getUserMetadata() {
		return userMetadata;
	}

	public void setContentType(String contentType) {
		this.contentType = contentType;
	}

	public String getContentType() {
		return contentType;
	}

	public void setCacheControl(String cacheControl) {
		this.cacheControl = cacheControl;
	}

	public void setContentDisposition(String contentDisposition) {
		this.contentDisposition = contentDisposition;
	}

	public void setContentEncoding(String contentEncoding) {
		this.contentEncoding = contentEncoding;
	}

	public void setContentLanguage(String contentLanguage) {
		this.contentLanguage = contentLanguage;
	}

	public void setExpires(Date expires) {
		this.expires = expires;
	}

	public void setStorageClass(String storageClass) {
		this.storageClass = storageClass;
	}

	public String getStorageClass() {
		return storageClass;
	}

	/**
	 * @param sourceVersionId version of the source object of a copy (only used by a copy), null for the
	 *            latest version
	 */
	public void setSourceVersionId(String sourceVersionId) {
		this.sourceVersionId = sourceVersionId == null || sourceVersionId.trim().isEmpty() ? null : sourceVersionId.trim();
	}

	public String getSourceVersionId() {
		return sourceVersionId;
	}

	/**
	 * @return true if the object metadata (and not only the storage class) is defined
	 */
	public boolean hasMetaData() {
		return userMetadata != null || contentType != null || cacheControl != null || contentDisposition != null || contentEncoding != null || contentLanguage != null
				|| expires != null;
	}

	public ObjectOptions copy() {
		ObjectOptions c = new ObjectOptions();
		c.userMetadata = userMetadata == null ? null : new LinkedHashMap<String, String>(userMetadata);
		c.contentType = contentType;
		c.cacheControl = cacheControl;
		c.contentDisposition = contentDisposition;
		c.contentEncoding = contentEncoding;
		c.contentLanguage = contentLanguage;
		c.expires = expires;
		c.storageClass = storageClass;
		c.sourceVersionId = sourceVersionId;
		return c;
	}

	/**
	 * @return the given options, with the content type set to the given value in case the options do
	 *         not define one themselves. The given options are not modified.
	 */
	public static ObjectOptions withDefaultContentType(ObjectOptions opts, String contentType) {
		if (contentType == null || (opts != null && opts.contentType != null)) return opts;
		ObjectOptions c = opts == null ? new ObjectOptions() : opts.copy();
		c.contentType = contentType;
		return c;
	}

	/**
	 * the user metadata as it is sent (case insensitive, as SDK v1 kept it)
	 */
	private Map<String, String> userMetadataToSend(Map<String, String> base) {
		if (userMetadata == null && base == null) return null;
		Map<String, String> map = new TreeMap<String, String>(String.CASE_INSENSITIVE_ORDER);
		if (base != null) map.putAll(base);
		if (userMetadata != null) map.putAll(userMetadata);
		return map;
	}

	public void applyTo(PutObjectRequest.Builder b) {
		Map<String, String> um = userMetadataToSend(null);
		if (um != null) b.metadata(um);
		if (contentType != null) b.contentType(contentType);
		if (cacheControl != null) b.cacheControl(cacheControl);
		if (contentDisposition != null) b.contentDisposition(contentDisposition);
		if (contentEncoding != null) b.contentEncoding(contentEncoding);
		if (contentLanguage != null) b.contentLanguage(contentLanguage);
		if (expires != null) b.expires(expires.toInstant());
		if (storageClass != null) b.storageClass(storageClass);
	}

	public void applyTo(CreateMultipartUploadRequest.Builder b) {
		Map<String, String> um = userMetadataToSend(null);
		if (um != null) b.metadata(um);
		if (contentType != null) b.contentType(contentType);
		if (cacheControl != null) b.cacheControl(cacheControl);
		if (contentDisposition != null) b.contentDisposition(contentDisposition);
		if (contentEncoding != null) b.contentEncoding(contentEncoding);
		if (contentLanguage != null) b.contentLanguage(contentLanguage);
		if (expires != null) b.expires(expires.toInstant());
		if (storageClass != null) b.storageClass(storageClass);
	}

	/**
	 * the storage class and the version of the source of a copy (not the metadata, see replaceMetadata)
	 */
	public void applyTo(CopyObjectRequest.Builder b) {
		if (storageClass != null) b.storageClass(storageClass);
		if (sourceVersionId != null) b.sourceVersionId(sourceVersionId);
	}

	/**
	 * the copy replaces the metadata: the metadata of the source (content headers, encryption, redirect and, if these
	 * options define none, the user metadata) with the values of these options on top
	 */
	public void replaceMetadata(CopyObjectRequest.Builder b, HeadObjectResponse source) {
		replaceMetadata(b, source, this);
	}

	/**
	 * a copy that replaces the metadata with the metadata of the source (opts null) or the source merged with the
	 * options
	 */
	public static void replaceMetadata(CopyObjectRequest.Builder b, HeadObjectResponse source, ObjectOptions opts) {
		b.metadataDirective(MetadataDirective.REPLACE);
		String ct = null, cc = null, cd = null, ce = null, cl = null;
		java.time.Instant exp = null;
		Map<String, String> um = null;
		if (source != null) {
			ct = source.contentType();
			cc = source.cacheControl();
			cd = source.contentDisposition();
			ce = source.contentEncoding();
			cl = source.contentLanguage();
			exp = httpExpires(source);
			if (source.serverSideEncryption() != null) b.serverSideEncryption(source.serverSideEncryptionAsString());
			if (source.ssekmsKeyId() != null) b.ssekmsKeyId(source.ssekmsKeyId());
			if (source.websiteRedirectLocation() != null) b.websiteRedirectLocation(source.websiteRedirectLocation());
			if (opts == null || opts.userMetadata == null) um = MetaDataStructs.userMetadata(source);
		}
		if (opts != null) {
			if (opts.contentType != null) ct = opts.contentType;
			if (opts.cacheControl != null) cc = opts.cacheControl;
			if (opts.contentDisposition != null) cd = opts.contentDisposition;
			if (opts.contentEncoding != null) ce = opts.contentEncoding;
			if (opts.contentLanguage != null) cl = opts.contentLanguage;
			if (opts.expires != null) exp = opts.expires.toInstant();
			um = opts.userMetadataToSend(um);
		}
		if (ct != null) b.contentType(ct);
		if (cc != null) b.cacheControl(cc);
		if (cd != null) b.contentDisposition(cd);
		if (ce != null) b.contentEncoding(ce);
		if (cl != null) b.contentLanguage(cl);
		if (exp != null) b.expires(exp);
		if (um != null && !um.isEmpty()) b.metadata(um);
	}

	/**
	 * the same for a multipart copy (the metadata is set when the upload is created)
	 */
	public static void replaceMetadata(CreateMultipartUploadRequest.Builder b, HeadObjectResponse source, ObjectOptions opts) {
		String ct = null, cc = null, cd = null, ce = null, cl = null;
		java.time.Instant exp = null;
		Map<String, String> um = null;
		if (source != null) {
			ct = source.contentType();
			cc = source.cacheControl();
			cd = source.contentDisposition();
			ce = source.contentEncoding();
			cl = source.contentLanguage();
			exp = httpExpires(source);
			if (source.serverSideEncryption() != null) b.serverSideEncryption(source.serverSideEncryptionAsString());
			if (source.ssekmsKeyId() != null) b.ssekmsKeyId(source.ssekmsKeyId());
			if (source.websiteRedirectLocation() != null) b.websiteRedirectLocation(source.websiteRedirectLocation());
			if (opts == null || opts.userMetadata == null) um = MetaDataStructs.userMetadata(source);
		}
		if (opts != null) {
			if (opts.contentType != null) ct = opts.contentType;
			if (opts.cacheControl != null) cc = opts.cacheControl;
			if (opts.contentDisposition != null) cd = opts.contentDisposition;
			if (opts.contentEncoding != null) ce = opts.contentEncoding;
			if (opts.contentLanguage != null) cl = opts.contentLanguage;
			if (opts.expires != null) exp = opts.expires.toInstant();
			um = opts.userMetadataToSend(um);
			if (opts.storageClass != null) b.storageClass(opts.storageClass);
		}
		if (ct != null) b.contentType(ct);
		if (cc != null) b.cacheControl(cc);
		if (cd != null) b.contentDisposition(cd);
		if (ce != null) b.contentEncoding(ce);
		if (cl != null) b.contentLanguage(cl);
		if (exp != null) b.expires(exp);
		if (um != null && !um.isEmpty()) b.metadata(um);
	}

	/**
	 * the Expires header of the response as date (SDK v1 kept it only if it could be parsed)
	 */
	static java.time.Instant httpExpires(HeadObjectResponse r) {
		String v = r.sdkHttpResponse() == null ? null : r.sdkHttpResponse().firstMatchingHeader("Expires").orElse(null);
		if (v == null) return null;
		try {
			return java.time.ZonedDateTime.parse(v.trim(), java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
		}
		catch (Exception e) {
			return null;
		}
	}
}
