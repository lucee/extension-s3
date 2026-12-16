package org.lucee.extension.resource.s3.model;

/**
 * writes an object
 */
public class PutObjectRequest {

	private String bucketName;
	private String key;
	private java.io.File file;
	private java.io.InputStream inputStream;
	private ObjectMetadata metadata;
	private CannedAccessControlList cannedAcl;
	private AccessControlList accessControlList;
	private String storageClass;
	private SSEAwsKeyManagementParams sSEAwsKeyManagementParams;
	private RequestClientOptions requestClientOptions = new RequestClientOptions();
	/** content of a stream without a known length, buffered once so the request can be sent again */
	public byte[] bufferedContent;

	public PutObjectRequest(String bucketName, String key, java.io.File file) {
		this.bucketName = bucketName;
		this.key = key;
		this.file = file;
	}

	public PutObjectRequest(String bucketName, String key, java.io.InputStream inputStream, ObjectMetadata metadata) {
		this.bucketName = bucketName;
		this.key = key;
		this.inputStream = inputStream;
		this.metadata = metadata;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public PutObjectRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public PutObjectRequest withKey(String key) {
		this.key = key;
		return this;
	}

	public java.io.File getFile() {
		return file;
	}

	public void setFile(java.io.File file) {
		this.file = file;
	}

	public PutObjectRequest withFile(java.io.File file) {
		this.file = file;
		return this;
	}

	public java.io.InputStream getInputStream() {
		return inputStream;
	}

	public void setInputStream(java.io.InputStream inputStream) {
		this.inputStream = inputStream;
	}

	public PutObjectRequest withInputStream(java.io.InputStream inputStream) {
		this.inputStream = inputStream;
		return this;
	}

	public ObjectMetadata getMetadata() {
		return metadata;
	}

	public void setMetadata(ObjectMetadata metadata) {
		this.metadata = metadata;
	}

	public PutObjectRequest withMetadata(ObjectMetadata metadata) {
		this.metadata = metadata;
		return this;
	}

	public CannedAccessControlList getCannedAcl() {
		return cannedAcl;
	}

	public void setCannedAcl(CannedAccessControlList cannedAcl) {
		this.cannedAcl = cannedAcl;
	}

	public PutObjectRequest withCannedAcl(CannedAccessControlList cannedAcl) {
		this.cannedAcl = cannedAcl;
		return this;
	}

	public AccessControlList getAccessControlList() {
		return accessControlList;
	}

	public void setAccessControlList(AccessControlList accessControlList) {
		this.accessControlList = accessControlList;
	}

	public PutObjectRequest withAccessControlList(AccessControlList accessControlList) {
		this.accessControlList = accessControlList;
		return this;
	}

	public String getStorageClass() {
		return storageClass;
	}

	public void setStorageClass(String storageClass) {
		this.storageClass = storageClass;
	}

	public PutObjectRequest withStorageClass(String storageClass) {
		this.storageClass = storageClass;
		return this;
	}

	public SSEAwsKeyManagementParams getSSEAwsKeyManagementParams() {
		return sSEAwsKeyManagementParams;
	}

	public void setSSEAwsKeyManagementParams(SSEAwsKeyManagementParams sSEAwsKeyManagementParams) {
		this.sSEAwsKeyManagementParams = sSEAwsKeyManagementParams;
	}

	public PutObjectRequest withSSEAwsKeyManagementParams(SSEAwsKeyManagementParams sSEAwsKeyManagementParams) {
		this.sSEAwsKeyManagementParams = sSEAwsKeyManagementParams;
		return this;
	}

	public RequestClientOptions getRequestClientOptions() {
		return requestClientOptions;
	}

	public void setRequestClientOptions(RequestClientOptions requestClientOptions) {
		this.requestClientOptions = requestClientOptions;
	}

	public PutObjectRequest withRequestClientOptions(RequestClientOptions requestClientOptions) {
		this.requestClientOptions = requestClientOptions;
		return this;
	}

}
