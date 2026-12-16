package org.lucee.extension.resource.s3.model;

/**
 * lists the multipart uploads in progress
 */
public class ListMultipartUploadsRequest {

	private String bucketName;
	private String prefix;
	private String keyMarker;
	private String uploadIdMarker;
	private Integer maxUploads;
	private String delimiter;

	public ListMultipartUploadsRequest(String bucketName) {
		this.bucketName = bucketName;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public ListMultipartUploadsRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getPrefix() {
		return prefix;
	}

	public void setPrefix(String prefix) {
		this.prefix = prefix;
	}

	public ListMultipartUploadsRequest withPrefix(String prefix) {
		this.prefix = prefix;
		return this;
	}

	public String getKeyMarker() {
		return keyMarker;
	}

	public void setKeyMarker(String keyMarker) {
		this.keyMarker = keyMarker;
	}

	public ListMultipartUploadsRequest withKeyMarker(String keyMarker) {
		this.keyMarker = keyMarker;
		return this;
	}

	public String getUploadIdMarker() {
		return uploadIdMarker;
	}

	public void setUploadIdMarker(String uploadIdMarker) {
		this.uploadIdMarker = uploadIdMarker;
	}

	public ListMultipartUploadsRequest withUploadIdMarker(String uploadIdMarker) {
		this.uploadIdMarker = uploadIdMarker;
		return this;
	}

	public Integer getMaxUploads() {
		return maxUploads;
	}

	public void setMaxUploads(Integer maxUploads) {
		this.maxUploads = maxUploads;
	}

	public ListMultipartUploadsRequest withMaxUploads(Integer maxUploads) {
		this.maxUploads = maxUploads;
		return this;
	}

	public String getDelimiter() {
		return delimiter;
	}

	public void setDelimiter(String delimiter) {
		this.delimiter = delimiter;
	}

	public ListMultipartUploadsRequest withDelimiter(String delimiter) {
		this.delimiter = delimiter;
		return this;
	}

}
