package org.lucee.extension.resource.s3.model;

/**
 * result of completing a multipart upload
 */
public class CompleteMultipartUploadResult {

	private String bucketName;
	private String key;
	private String location;
	private String eTag;
	private String versionId;

	public CompleteMultipartUploadResult() {
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public CompleteMultipartUploadResult withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public CompleteMultipartUploadResult withKey(String key) {
		this.key = key;
		return this;
	}

	public String getLocation() {
		return location;
	}

	public void setLocation(String location) {
		this.location = location;
	}

	public CompleteMultipartUploadResult withLocation(String location) {
		this.location = location;
		return this;
	}

	public String getETag() {
		return eTag;
	}

	public void setETag(String eTag) {
		this.eTag = eTag;
	}

	public CompleteMultipartUploadResult withETag(String eTag) {
		this.eTag = eTag;
		return this;
	}

	public String getVersionId() {
		return versionId;
	}

	public void setVersionId(String versionId) {
		this.versionId = versionId;
	}

	public CompleteMultipartUploadResult withVersionId(String versionId) {
		this.versionId = versionId;
		return this;
	}

}
