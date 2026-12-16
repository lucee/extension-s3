package org.lucee.extension.resource.s3.model;

/**
 * reads an object (optionally a version and a byte range)
 */
public class GetObjectRequest {

	private String bucketName;
	private String key;
	private String versionId;
	private long[] range;

	public GetObjectRequest(String bucketName, String key) {
		this.bucketName = bucketName;
		this.key = key;
	}

	public GetObjectRequest(String bucketName, String key, String versionId) {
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

	public GetObjectRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public GetObjectRequest withKey(String key) {
		this.key = key;
		return this;
	}

	public String getVersionId() {
		return versionId;
	}

	public void setVersionId(String versionId) {
		this.versionId = versionId;
	}

	public GetObjectRequest withVersionId(String versionId) {
		this.versionId = versionId;
		return this;
	}

	public long[] getRange() {
		return range;
	}

	public void setRange(long[] range) {
		this.range = range;
	}

	public GetObjectRequest withRange(long[] range) {
		this.range = range;
		return this;
	}

	public void setRange(long start, long end) {
		this.range = new long[] { start, end };
	}

	/** from start to the end of the object */
	public void setRange(long start) {
		this.range = new long[] { start, -1 };
	}

	public GetObjectRequest withRange(long start, long end) {
		setRange(start, end);
		return this;
	}

}
