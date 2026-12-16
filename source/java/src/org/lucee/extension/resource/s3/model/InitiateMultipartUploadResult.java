package org.lucee.extension.resource.s3.model;

/**
 * result of starting a multipart upload
 */
public class InitiateMultipartUploadResult {

	private String bucketName;
	private String key;
	private String uploadId;

	public InitiateMultipartUploadResult() {
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public InitiateMultipartUploadResult withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public InitiateMultipartUploadResult withKey(String key) {
		this.key = key;
		return this;
	}

	public String getUploadId() {
		return uploadId;
	}

	public void setUploadId(String uploadId) {
		this.uploadId = uploadId;
	}

	public InitiateMultipartUploadResult withUploadId(String uploadId) {
		this.uploadId = uploadId;
		return this;
	}

}
