package org.lucee.extension.resource.s3.model;

/**
 * copies an object
 */
public class CopyObjectRequest {

	private String sourceBucketName;
	private String sourceKey;
	private String sourceVersionId;
	private String destinationBucketName;
	private String destinationKey;
	private ObjectMetadata newObjectMetadata;
	private CannedAccessControlList cannedAccessControlList;
	private AccessControlList accessControlList;
	private String storageClass;
	private SSEAwsKeyManagementParams sSEAwsKeyManagementParams;

	public CopyObjectRequest(String sourceBucketName, String sourceKey, String destinationBucketName, String destinationKey) {
		this.sourceBucketName = sourceBucketName;
		this.sourceKey = sourceKey;
		this.destinationBucketName = destinationBucketName;
		this.destinationKey = destinationKey;
	}

	public CopyObjectRequest(String sourceBucketName, String sourceKey, String sourceVersionId, String destinationBucketName, String destinationKey) {
		this.sourceBucketName = sourceBucketName;
		this.sourceKey = sourceKey;
		this.sourceVersionId = sourceVersionId;
		this.destinationBucketName = destinationBucketName;
		this.destinationKey = destinationKey;
	}

	public String getSourceBucketName() {
		return sourceBucketName;
	}

	public void setSourceBucketName(String sourceBucketName) {
		this.sourceBucketName = sourceBucketName;
	}

	public CopyObjectRequest withSourceBucketName(String sourceBucketName) {
		this.sourceBucketName = sourceBucketName;
		return this;
	}

	public String getSourceKey() {
		return sourceKey;
	}

	public void setSourceKey(String sourceKey) {
		this.sourceKey = sourceKey;
	}

	public CopyObjectRequest withSourceKey(String sourceKey) {
		this.sourceKey = sourceKey;
		return this;
	}

	public String getSourceVersionId() {
		return sourceVersionId;
	}

	public void setSourceVersionId(String sourceVersionId) {
		this.sourceVersionId = sourceVersionId;
	}

	public CopyObjectRequest withSourceVersionId(String sourceVersionId) {
		this.sourceVersionId = sourceVersionId;
		return this;
	}

	public String getDestinationBucketName() {
		return destinationBucketName;
	}

	public void setDestinationBucketName(String destinationBucketName) {
		this.destinationBucketName = destinationBucketName;
	}

	public CopyObjectRequest withDestinationBucketName(String destinationBucketName) {
		this.destinationBucketName = destinationBucketName;
		return this;
	}

	public String getDestinationKey() {
		return destinationKey;
	}

	public void setDestinationKey(String destinationKey) {
		this.destinationKey = destinationKey;
	}

	public CopyObjectRequest withDestinationKey(String destinationKey) {
		this.destinationKey = destinationKey;
		return this;
	}

	public ObjectMetadata getNewObjectMetadata() {
		return newObjectMetadata;
	}

	public void setNewObjectMetadata(ObjectMetadata newObjectMetadata) {
		this.newObjectMetadata = newObjectMetadata;
	}

	public CopyObjectRequest withNewObjectMetadata(ObjectMetadata newObjectMetadata) {
		this.newObjectMetadata = newObjectMetadata;
		return this;
	}

	public CannedAccessControlList getCannedAccessControlList() {
		return cannedAccessControlList;
	}

	public void setCannedAccessControlList(CannedAccessControlList cannedAccessControlList) {
		this.cannedAccessControlList = cannedAccessControlList;
	}

	public CopyObjectRequest withCannedAccessControlList(CannedAccessControlList cannedAccessControlList) {
		this.cannedAccessControlList = cannedAccessControlList;
		return this;
	}

	public AccessControlList getAccessControlList() {
		return accessControlList;
	}

	public void setAccessControlList(AccessControlList accessControlList) {
		this.accessControlList = accessControlList;
	}

	public CopyObjectRequest withAccessControlList(AccessControlList accessControlList) {
		this.accessControlList = accessControlList;
		return this;
	}

	public String getStorageClass() {
		return storageClass;
	}

	public void setStorageClass(String storageClass) {
		this.storageClass = storageClass;
	}

	public CopyObjectRequest withStorageClass(String storageClass) {
		this.storageClass = storageClass;
		return this;
	}

	public SSEAwsKeyManagementParams getSSEAwsKeyManagementParams() {
		return sSEAwsKeyManagementParams;
	}

	public void setSSEAwsKeyManagementParams(SSEAwsKeyManagementParams sSEAwsKeyManagementParams) {
		this.sSEAwsKeyManagementParams = sSEAwsKeyManagementParams;
	}

	public CopyObjectRequest withSSEAwsKeyManagementParams(SSEAwsKeyManagementParams sSEAwsKeyManagementParams) {
		this.sSEAwsKeyManagementParams = sSEAwsKeyManagementParams;
		return this;
	}

}
