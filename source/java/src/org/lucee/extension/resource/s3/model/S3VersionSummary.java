package org.lucee.extension.resource.s3.model;

import java.util.Date;

/**
 * an entry of a version listing (a version or a delete marker)
 */
public class S3VersionSummary {

	private String bucketName;
	private String key;
	private String versionId;
	private boolean isLatest;
	private Date lastModified;
	private Owner owner;
	private long size;
	private String eTag;
	private String storageClass;
	private boolean isDeleteMarker;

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

	public String getVersionId() {
		return versionId;
	}

	public void setVersionId(String versionId) {
		this.versionId = versionId;
	}

	public boolean isLatest() {
		return isLatest;
	}

	public void setIsLatest(boolean isLatest) {
		this.isLatest = isLatest;
	}

	public Date getLastModified() {
		return lastModified;
	}

	public void setLastModified(Date lastModified) {
		this.lastModified = lastModified;
	}

	public Owner getOwner() {
		return owner;
	}

	public void setOwner(Owner owner) {
		this.owner = owner;
	}

	public long getSize() {
		return size;
	}

	public void setSize(long size) {
		this.size = size;
	}

	public String getETag() {
		return eTag;
	}

	public void setETag(String eTag) {
		this.eTag = eTag;
	}

	public String getStorageClass() {
		return storageClass;
	}

	public void setStorageClass(String storageClass) {
		this.storageClass = storageClass;
	}

	public boolean isDeleteMarker() {
		return isDeleteMarker;
	}

	public void setIsDeleteMarker(boolean isDeleteMarker) {
		this.isDeleteMarker = isDeleteMarker;
	}
}
