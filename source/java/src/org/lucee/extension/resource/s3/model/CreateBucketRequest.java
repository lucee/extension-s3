package org.lucee.extension.resource.s3.model;

/**
 * creates a bucket
 */
public class CreateBucketRequest {

	private String bucketName;
	private String region;
	private CannedAccessControlList cannedAcl;
	private AccessControlList accessControlList;

	public CreateBucketRequest(String bucketName) {
		this.bucketName = bucketName;
	}

	public CreateBucketRequest(String bucketName, String region) {
		this.bucketName = bucketName;
		this.region = region;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public CreateBucketRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getRegion() {
		return region;
	}

	public void setRegion(String region) {
		this.region = region;
	}

	public CreateBucketRequest withRegion(String region) {
		this.region = region;
		return this;
	}

	public CannedAccessControlList getCannedAcl() {
		return cannedAcl;
	}

	public void setCannedAcl(CannedAccessControlList cannedAcl) {
		this.cannedAcl = cannedAcl;
	}

	public CreateBucketRequest withCannedAcl(CannedAccessControlList cannedAcl) {
		this.cannedAcl = cannedAcl;
		return this;
	}

	public AccessControlList getAccessControlList() {
		return accessControlList;
	}

	public void setAccessControlList(AccessControlList accessControlList) {
		this.accessControlList = accessControlList;
	}

	public CreateBucketRequest withAccessControlList(AccessControlList accessControlList) {
		this.accessControlList = accessControlList;
		return this;
	}

}
