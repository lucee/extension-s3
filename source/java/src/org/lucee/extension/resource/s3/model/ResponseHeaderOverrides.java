package org.lucee.extension.resource.s3.model;

/**
 * headers the response of a (presigned) GET should have instead of the stored ones
 */
public class ResponseHeaderOverrides {

	private String contentType;
	private String contentLanguage;
	private String expires;
	private String cacheControl;
	private String contentDisposition;
	private String contentEncoding;

	public ResponseHeaderOverrides() {
	}

	public String getContentType() {
		return contentType;
	}

	public void setContentType(String contentType) {
		this.contentType = contentType;
	}

	public ResponseHeaderOverrides withContentType(String contentType) {
		this.contentType = contentType;
		return this;
	}

	public String getContentLanguage() {
		return contentLanguage;
	}

	public void setContentLanguage(String contentLanguage) {
		this.contentLanguage = contentLanguage;
	}

	public ResponseHeaderOverrides withContentLanguage(String contentLanguage) {
		this.contentLanguage = contentLanguage;
		return this;
	}

	public String getExpires() {
		return expires;
	}

	public void setExpires(String expires) {
		this.expires = expires;
	}

	public ResponseHeaderOverrides withExpires(String expires) {
		this.expires = expires;
		return this;
	}

	public String getCacheControl() {
		return cacheControl;
	}

	public void setCacheControl(String cacheControl) {
		this.cacheControl = cacheControl;
	}

	public ResponseHeaderOverrides withCacheControl(String cacheControl) {
		this.cacheControl = cacheControl;
		return this;
	}

	public String getContentDisposition() {
		return contentDisposition;
	}

	public void setContentDisposition(String contentDisposition) {
		this.contentDisposition = contentDisposition;
	}

	public ResponseHeaderOverrides withContentDisposition(String contentDisposition) {
		this.contentDisposition = contentDisposition;
		return this;
	}

	public String getContentEncoding() {
		return contentEncoding;
	}

	public void setContentEncoding(String contentEncoding) {
		this.contentEncoding = contentEncoding;
	}

	public ResponseHeaderOverrides withContentEncoding(String contentEncoding) {
		this.contentEncoding = contentEncoding;
		return this;
	}

	public static final String RESPONSE_HEADER_CONTENT_TYPE = "response-content-type";
	public static final String RESPONSE_HEADER_CONTENT_LANGUAGE = "response-content-language";
	public static final String RESPONSE_HEADER_EXPIRES = "response-expires";
	public static final String RESPONSE_HEADER_CACHE_CONTROL = "response-cache-control";
	public static final String RESPONSE_HEADER_CONTENT_DISPOSITION = "response-content-disposition";
	public static final String RESPONSE_HEADER_CONTENT_ENCODING = "response-content-encoding";

	/** the query parameters in the order SDK v1 added them */
	public java.util.Map<String, String> toParameters() {
		java.util.Map<String, String> map = new java.util.LinkedHashMap<String, String>();
		if (contentType != null) map.put(RESPONSE_HEADER_CONTENT_TYPE, contentType);
		if (contentLanguage != null) map.put(RESPONSE_HEADER_CONTENT_LANGUAGE, contentLanguage);
		if (expires != null) map.put(RESPONSE_HEADER_EXPIRES, expires);
		if (cacheControl != null) map.put(RESPONSE_HEADER_CACHE_CONTROL, cacheControl);
		if (contentDisposition != null) map.put(RESPONSE_HEADER_CONTENT_DISPOSITION, contentDisposition);
		if (contentEncoding != null) map.put(RESPONSE_HEADER_CONTENT_ENCODING, contentEncoding);
		return map;
	}

}
