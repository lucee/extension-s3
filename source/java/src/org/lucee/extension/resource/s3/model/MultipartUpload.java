package org.lucee.extension.resource.s3.model;

/**
 * a multipart upload in progress
 */
public class MultipartUpload {

	private String key;
	private String uploadId;
	private Owner owner;
	private Owner initiator;
	private String storageClass;
	private java.util.Date initiated;

	public MultipartUpload() {
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public MultipartUpload withKey(String key) {
		this.key = key;
		return this;
	}

	public String getUploadId() {
		return uploadId;
	}

	public void setUploadId(String uploadId) {
		this.uploadId = uploadId;
	}

	public MultipartUpload withUploadId(String uploadId) {
		this.uploadId = uploadId;
		return this;
	}

	public Owner getOwner() {
		return owner;
	}

	public void setOwner(Owner owner) {
		this.owner = owner;
	}

	public MultipartUpload withOwner(Owner owner) {
		this.owner = owner;
		return this;
	}

	public Owner getInitiator() {
		return initiator;
	}

	public void setInitiator(Owner initiator) {
		this.initiator = initiator;
	}

	public MultipartUpload withInitiator(Owner initiator) {
		this.initiator = initiator;
		return this;
	}

	public String getStorageClass() {
		return storageClass;
	}

	public void setStorageClass(String storageClass) {
		this.storageClass = storageClass;
	}

	public MultipartUpload withStorageClass(String storageClass) {
		this.storageClass = storageClass;
		return this;
	}

	public java.util.Date getInitiated() {
		return initiated;
	}

	public void setInitiated(java.util.Date initiated) {
		this.initiated = initiated;
	}

	public MultipartUpload withInitiated(java.util.Date initiated) {
		this.initiated = initiated;
		return this;
	}

}
