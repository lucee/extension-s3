package org.lucee.extension.resource.s3.model;

/**
 * starts a multipart upload
 */
public class InitiateMultipartUploadRequest {

	private String bucketName;
	private String key;
	private ObjectMetadata objectMetadata;
	private CannedAccessControlList cannedACL;
	private AccessControlList accessControlList;
	private String storageClass;
	private SSEAwsKeyManagementParams sSEAwsKeyManagementParams;

	public InitiateMultipartUploadRequest(String bucketName, String key) {
		this.bucketName = bucketName;
		this.key = key;
	}

	public InitiateMultipartUploadRequest(String bucketName, String key, ObjectMetadata objectMetadata) {
		this.bucketName = bucketName;
		this.key = key;
		this.objectMetadata = objectMetadata;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public InitiateMultipartUploadRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public InitiateMultipartUploadRequest withKey(String key) {
		this.key = key;
		return this;
	}

	public ObjectMetadata getObjectMetadata() {
		return objectMetadata;
	}

	public void setObjectMetadata(ObjectMetadata objectMetadata) {
		this.objectMetadata = objectMetadata;
	}

	public InitiateMultipartUploadRequest withObjectMetadata(ObjectMetadata objectMetadata) {
		this.objectMetadata = objectMetadata;
		return this;
	}

	public CannedAccessControlList getCannedACL() {
		return cannedACL;
	}

	public void setCannedACL(CannedAccessControlList cannedACL) {
		this.cannedACL = cannedACL;
	}

	public InitiateMultipartUploadRequest withCannedACL(CannedAccessControlList cannedACL) {
		this.cannedACL = cannedACL;
		return this;
	}

	public AccessControlList getAccessControlList() {
		return accessControlList;
	}

	public void setAccessControlList(AccessControlList accessControlList) {
		this.accessControlList = accessControlList;
	}

	public InitiateMultipartUploadRequest withAccessControlList(AccessControlList accessControlList) {
		this.accessControlList = accessControlList;
		return this;
	}

	public String getStorageClass() {
		return storageClass;
	}

	public void setStorageClass(String storageClass) {
		this.storageClass = storageClass;
	}

	public InitiateMultipartUploadRequest withStorageClass(String storageClass) {
		this.storageClass = storageClass;
		return this;
	}

	public SSEAwsKeyManagementParams getSSEAwsKeyManagementParams() {
		return sSEAwsKeyManagementParams;
	}

	public void setSSEAwsKeyManagementParams(SSEAwsKeyManagementParams sSEAwsKeyManagementParams) {
		this.sSEAwsKeyManagementParams = sSEAwsKeyManagementParams;
	}

	public InitiateMultipartUploadRequest withSSEAwsKeyManagementParams(SSEAwsKeyManagementParams sSEAwsKeyManagementParams) {
		this.sSEAwsKeyManagementParams = sSEAwsKeyManagementParams;
		return this;
	}

}
