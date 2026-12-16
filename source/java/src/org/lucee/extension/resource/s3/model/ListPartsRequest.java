package org.lucee.extension.resource.s3.model;

/**
 * lists the uploaded parts of a multipart upload
 */
public class ListPartsRequest {

	private String bucketName;
	private String key;
	private String uploadId;
	private Integer partNumberMarker;
	private Integer maxParts;

	public ListPartsRequest(String bucketName, String key, String uploadId) {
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

	public ListPartsRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public ListPartsRequest withKey(String key) {
		this.key = key;
		return this;
	}

	public String getUploadId() {
		return uploadId;
	}

	public void setUploadId(String uploadId) {
		this.uploadId = uploadId;
	}

	public ListPartsRequest withUploadId(String uploadId) {
		this.uploadId = uploadId;
		return this;
	}

	public Integer getPartNumberMarker() {
		return partNumberMarker;
	}

	public void setPartNumberMarker(Integer partNumberMarker) {
		this.partNumberMarker = partNumberMarker;
	}

	public ListPartsRequest withPartNumberMarker(Integer partNumberMarker) {
		this.partNumberMarker = partNumberMarker;
		return this;
	}

	public Integer getMaxParts() {
		return maxParts;
	}

	public void setMaxParts(Integer maxParts) {
		this.maxParts = maxParts;
	}

	public ListPartsRequest withMaxParts(Integer maxParts) {
		this.maxParts = maxParts;
		return this;
	}

}
