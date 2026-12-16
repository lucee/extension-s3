package org.lucee.extension.resource.s3.model;

import java.util.Date;

/**
 * an entry of an object listing
 */
public class S3ObjectSummary {

	private String bucketName;
	private String key;
	private String eTag;
	private long size;
	private Date lastModified;
	private String storageClass;
	private Owner owner;

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public String getETag() {
		return eTag;
	}

	public void setETag(String eTag) {
		this.eTag = eTag;
	}

	public long getSize() {
		return size;
	}

	public void setSize(long size) {
		this.size = size;
	}

	public Date getLastModified() {
		return lastModified;
	}

	public void setLastModified(Date lastModified) {
		this.lastModified = lastModified;
	}

	public String getStorageClass() {
		return storageClass;
	}

	public void setStorageClass(String storageClass) {
		this.storageClass = storageClass;
	}

	public Owner getOwner() {
		return owner;
	}

	public void setOwner(Owner owner) {
		this.owner = owner;
	}

	@Override
	public String toString() {
		return "S3ObjectSummary{bucketName='" + bucketName + "', key='" + key + "', eTag='" + eTag + "', size=" + size + ", lastModified=" + lastModified + ", storageClass='"
				+ storageClass + "', owner=" + owner + "}";
	}
}
