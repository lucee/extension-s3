package org.lucee.extension.resource.s3.model;

/**
 * reads the metadata of an object (HEAD)
 */
public class GetObjectMetadataRequest {

	private String bucketName;
	private String key;
	private String versionId;

	public GetObjectMetadataRequest(String bucketName, String key) {
		this.bucketName = bucketName;
		this.key = key;
	}

	public GetObjectMetadataRequest(String bucketName, String key, String versionId) {
		this.bucketName = bucketName;
		this.key = key;
		this.versionId = versionId;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public GetObjectMetadataRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public GetObjectMetadataRequest withKey(String key) {
		this.key = key;
		return this;
	}

	public String getVersionId() {
		return versionId;
	}

	public void setVersionId(String versionId) {
		this.versionId = versionId;
	}

	public GetObjectMetadataRequest withVersionId(String versionId) {
		this.versionId = versionId;
		return this;
	}

}
