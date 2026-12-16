package org.lucee.extension.resource.s3.model;

/**
 * completes a multipart upload
 */
public class CompleteMultipartUploadRequest {

	private String bucketName;
	private String key;
	private String uploadId;
	private java.util.List<PartETag> partETags;

	public CompleteMultipartUploadRequest() {
	}

	public CompleteMultipartUploadRequest(String bucketName, String key, String uploadId, java.util.List<PartETag> partETags) {
		this.bucketName = bucketName;
		this.key = key;
		this.uploadId = uploadId;
		this.partETags = partETags;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public CompleteMultipartUploadRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public CompleteMultipartUploadRequest withKey(String key) {
		this.key = key;
		return this;
	}

	public String getUploadId() {
		return uploadId;
	}

	public void setUploadId(String uploadId) {
		this.uploadId = uploadId;
	}

	public CompleteMultipartUploadRequest withUploadId(String uploadId) {
		this.uploadId = uploadId;
		return this;
	}

	public java.util.List<PartETag> getPartETags() {
		return partETags;
	}

	public void setPartETags(java.util.List<PartETag> partETags) {
		this.partETags = partETags;
	}

	public CompleteMultipartUploadRequest withPartETags(java.util.List<PartETag> partETags) {
		this.partETags = partETags;
		return this;
	}

}
