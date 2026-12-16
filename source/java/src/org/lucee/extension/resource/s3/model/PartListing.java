package org.lucee.extension.resource.s3.model;

/**
 * one page of the uploaded parts of a multipart upload
 */
public class PartListing {

	private String bucketName;
	private String key;
	private String uploadId;
	private java.util.List<PartSummary> parts = new java.util.ArrayList<PartSummary>();
	private Integer nextPartNumberMarker;
	private boolean truncated;
	private Owner owner;
	private Owner initiator;
	private String storageClass;

	public PartListing() {
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public PartListing withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public PartListing withKey(String key) {
		this.key = key;
		return this;
	}

	public String getUploadId() {
		return uploadId;
	}

	public void setUploadId(String uploadId) {
		this.uploadId = uploadId;
	}

	public PartListing withUploadId(String uploadId) {
		this.uploadId = uploadId;
		return this;
	}

	public java.util.List<PartSummary> getParts() {
		return parts;
	}

	public void setParts(java.util.List<PartSummary> parts) {
		this.parts = parts;
	}

	public PartListing withParts(java.util.List<PartSummary> parts) {
		this.parts = parts;
		return this;
	}

	public Integer getNextPartNumberMarker() {
		return nextPartNumberMarker;
	}

	public void setNextPartNumberMarker(Integer nextPartNumberMarker) {
		this.nextPartNumberMarker = nextPartNumberMarker;
	}

	public PartListing withNextPartNumberMarker(Integer nextPartNumberMarker) {
		this.nextPartNumberMarker = nextPartNumberMarker;
		return this;
	}

	public boolean isTruncated() {
		return truncated;
	}

	public void setTruncated(boolean truncated) {
		this.truncated = truncated;
	}

	public PartListing withTruncated(boolean truncated) {
		this.truncated = truncated;
		return this;
	}

	public Owner getOwner() {
		return owner;
	}

	public void setOwner(Owner owner) {
		this.owner = owner;
	}

	public PartListing withOwner(Owner owner) {
		this.owner = owner;
		return this;
	}

	public Owner getInitiator() {
		return initiator;
	}

	public void setInitiator(Owner initiator) {
		this.initiator = initiator;
	}

	public PartListing withInitiator(Owner initiator) {
		this.initiator = initiator;
		return this;
	}

	public String getStorageClass() {
		return storageClass;
	}

	public void setStorageClass(String storageClass) {
		this.storageClass = storageClass;
	}

	public PartListing withStorageClass(String storageClass) {
		this.storageClass = storageClass;
		return this;
	}

}
