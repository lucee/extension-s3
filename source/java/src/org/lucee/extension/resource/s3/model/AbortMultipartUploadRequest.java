package org.lucee.extension.resource.s3.model;

/**
 * aborts a multipart upload
 */
public class AbortMultipartUploadRequest {

	private String bucketName;
	private String key;
	private String uploadId;

	public AbortMultipartUploadRequest(String bucketName, String key, String uploadId) {
		this.bucketName = bucketName;
		this.key = key;
		this.uploadId = uploadId;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public AbortMultipartUploadRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public AbortMultipartUploadRequest withKey(String key) {
		this.key = key;
		return this;
	}

	public String getUploadId() {
		return uploadId;
	}

	public void setUploadId(String uploadId) {
		this.uploadId = uploadId;
	}

	public AbortMultipartUploadRequest withUploadId(String uploadId) {
		this.uploadId = uploadId;
		return this;
	}

}
