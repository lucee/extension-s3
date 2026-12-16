package org.lucee.extension.resource.s3.model;

/**
 * definition of a presigned URL
 */
public class GeneratePresignedUrlRequest {

	private String bucketName;
	private String key;
	private HttpMethod method = HttpMethod.GET;
	private java.util.Date expiration;
	private String versionId;
	private String contentType;
	private String contentMd5;
	private ResponseHeaderOverrides responseHeaders;
	private SSEAlgorithm sSEAlgorithm;
	private SSECustomerKey sSECustomerKey;
	private String kmsCmkId;
	private boolean zeroByteContent;

	public GeneratePresignedUrlRequest(String bucketName, String key) {
		this.bucketName = bucketName;
		this.key = key;
	}

	public GeneratePresignedUrlRequest(String bucketName, String key, HttpMethod method) {
		this.bucketName = bucketName;
		this.key = key;
		this.method = method;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public GeneratePresignedUrlRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public GeneratePresignedUrlRequest withKey(String key) {
		this.key = key;
		return this;
	}

	public HttpMethod getMethod() {
		return method;
	}

	public void setMethod(HttpMethod method) {
		this.method = method;
	}

	public GeneratePresignedUrlRequest withMethod(HttpMethod method) {
		this.method = method;
		return this;
	}

	public java.util.Date getExpiration() {
		return expiration;
	}

	public void setExpiration(java.util.Date expiration) {
		this.expiration = expiration;
	}

	public GeneratePresignedUrlRequest withExpiration(java.util.Date expiration) {
		this.expiration = expiration;
		return this;
	}

	public String getVersionId() {
		return versionId;
	}

	public void setVersionId(String versionId) {
		this.versionId = versionId;
	}

	public GeneratePresignedUrlRequest withVersionId(String versionId) {
		this.versionId = versionId;
		return this;
	}

	public String getContentType() {
		return contentType;
	}

	public void setContentType(String contentType) {
		this.contentType = contentType;
	}

	public GeneratePresignedUrlRequest withContentType(String contentType) {
		this.contentType = contentType;
		return this;
	}

	public String getContentMd5() {
		return contentMd5;
	}

	public void setContentMd5(String contentMd5) {
		this.contentMd5 = contentMd5;
	}

	public GeneratePresignedUrlRequest withContentMd5(String contentMd5) {
		this.contentMd5 = contentMd5;
		return this;
	}

	public ResponseHeaderOverrides getResponseHeaders() {
		return responseHeaders;
	}

	public void setResponseHeaders(ResponseHeaderOverrides responseHeaders) {
		this.responseHeaders = responseHeaders;
	}

	public GeneratePresignedUrlRequest withResponseHeaders(ResponseHeaderOverrides responseHeaders) {
		this.responseHeaders = responseHeaders;
		return this;
	}

	public SSEAlgorithm getSSEAlgorithm() {
		return sSEAlgorithm;
	}

	public void setSSEAlgorithm(SSEAlgorithm sSEAlgorithm) {
		this.sSEAlgorithm = sSEAlgorithm;
	}

	public GeneratePresignedUrlRequest withSSEAlgorithm(SSEAlgorithm sSEAlgorithm) {
		this.sSEAlgorithm = sSEAlgorithm;
		return this;
	}

	public SSECustomerKey getSSECustomerKey() {
		return sSECustomerKey;
	}

	public void setSSECustomerKey(SSECustomerKey sSECustomerKey) {
		this.sSECustomerKey = sSECustomerKey;
	}

	public GeneratePresignedUrlRequest withSSECustomerKey(SSECustomerKey sSECustomerKey) {
		this.sSECustomerKey = sSECustomerKey;
		return this;
	}

	public String getKmsCmkId() {
		return kmsCmkId;
	}

	public void setKmsCmkId(String kmsCmkId) {
		this.kmsCmkId = kmsCmkId;
	}

	public GeneratePresignedUrlRequest withKmsCmkId(String kmsCmkId) {
		this.kmsCmkId = kmsCmkId;
		return this;
	}

	public boolean isZeroByteContent() {
		return zeroByteContent;
	}

	public void setZeroByteContent(boolean zeroByteContent) {
		this.zeroByteContent = zeroByteContent;
	}

	public GeneratePresignedUrlRequest withZeroByteContent(boolean zeroByteContent) {
		this.zeroByteContent = zeroByteContent;
		return this;
	}

	private final java.util.Map<String, String> requestParameters = new java.util.LinkedHashMap<String, String>();
	private final java.util.Map<String, String> customRequestHeaders = new java.util.LinkedHashMap<String, String>();

	public void addRequestParameter(String key, String value) {
		requestParameters.put(key, value);
	}

	public java.util.Map<String, String> getRequestParameters() {
		return requestParameters;
	}

	public String putCustomRequestHeader(String name, String value) {
		return customRequestHeaders.put(name, value);
	}

	public java.util.Map<String, String> getCustomRequestHeaders() {
		return customRequestHeaders;
	}

	public GeneratePresignedUrlRequest withZeroByteContent(Boolean zeroByteContent) {
		this.zeroByteContent = zeroByteContent != null && zeroByteContent.booleanValue();
		return this;
	}

}
