package org.lucee.extension.resource.s3.model;

/**
 * one page of the multipart uploads in progress
 */
public class MultipartUploadListing {

	private String bucketName;
	private java.util.List<MultipartUpload> multipartUploads = new java.util.ArrayList<MultipartUpload>();
	private String nextKeyMarker;
	private String nextUploadIdMarker;
	private boolean truncated;
	private String keyMarker;
	private String uploadIdMarker;
	private String prefix;
	private java.util.List<String> commonPrefixes = new java.util.ArrayList<String>();

	public MultipartUploadListing() {
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public MultipartUploadListing withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public java.util.List<MultipartUpload> getMultipartUploads() {
		return multipartUploads;
	}

	public void setMultipartUploads(java.util.List<MultipartUpload> multipartUploads) {
		this.multipartUploads = multipartUploads;
	}

	public MultipartUploadListing withMultipartUploads(java.util.List<MultipartUpload> multipartUploads) {
		this.multipartUploads = multipartUploads;
		return this;
	}

	public String getNextKeyMarker() {
		return nextKeyMarker;
	}

	public void setNextKeyMarker(String nextKeyMarker) {
		this.nextKeyMarker = nextKeyMarker;
	}

	public MultipartUploadListing withNextKeyMarker(String nextKeyMarker) {
		this.nextKeyMarker = nextKeyMarker;
		return this;
	}

	public String getNextUploadIdMarker() {
		return nextUploadIdMarker;
	}

	public void setNextUploadIdMarker(String nextUploadIdMarker) {
		this.nextUploadIdMarker = nextUploadIdMarker;
	}

	public MultipartUploadListing withNextUploadIdMarker(String nextUploadIdMarker) {
		this.nextUploadIdMarker = nextUploadIdMarker;
		return this;
	}

	public boolean isTruncated() {
		return truncated;
	}

	public void setTruncated(boolean truncated) {
		this.truncated = truncated;
	}

	public MultipartUploadListing withTruncated(boolean truncated) {
		this.truncated = truncated;
		return this;
	}

	public String getKeyMarker() {
		return keyMarker;
	}

	public void setKeyMarker(String keyMarker) {
		this.keyMarker = keyMarker;
	}

	public MultipartUploadListing withKeyMarker(String keyMarker) {
		this.keyMarker = keyMarker;
		return this;
	}

	public String getUploadIdMarker() {
		return uploadIdMarker;
	}

	public void setUploadIdMarker(String uploadIdMarker) {
		this.uploadIdMarker = uploadIdMarker;
	}

	public MultipartUploadListing withUploadIdMarker(String uploadIdMarker) {
		this.uploadIdMarker = uploadIdMarker;
		return this;
	}

	public String getPrefix() {
		return prefix;
	}

	public void setPrefix(String prefix) {
		this.prefix = prefix;
	}

	public MultipartUploadListing withPrefix(String prefix) {
		this.prefix = prefix;
		return this;
	}

	public java.util.List<String> getCommonPrefixes() {
		return commonPrefixes;
	}

	public void setCommonPrefixes(java.util.List<String> commonPrefixes) {
		this.commonPrefixes = commonPrefixes;
	}

	public MultipartUploadListing withCommonPrefixes(java.util.List<String> commonPrefixes) {
		this.commonPrefixes = commonPrefixes;
		return this;
	}

}
