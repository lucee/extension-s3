package org.lucee.extension.resource.s3.model;

/**
 * uploads one part of a multipart upload, from a stream or from a section of a file
 */
public class UploadPartRequest {

	private String bucketName;
	private String key;
	private String uploadId;
	private int partNumber;
	private long partSize;
	private java.io.InputStream inputStream;
	private java.io.File file;
	private long fileOffset;
	private boolean lastPart;
	private String md5Digest;

	public UploadPartRequest() {
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public UploadPartRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public UploadPartRequest withKey(String key) {
		this.key = key;
		return this;
	}

	public String getUploadId() {
		return uploadId;
	}

	public void setUploadId(String uploadId) {
		this.uploadId = uploadId;
	}

	public UploadPartRequest withUploadId(String uploadId) {
		this.uploadId = uploadId;
		return this;
	}

	public int getPartNumber() {
		return partNumber;
	}

	public void setPartNumber(int partNumber) {
		this.partNumber = partNumber;
	}

	public UploadPartRequest withPartNumber(int partNumber) {
		this.partNumber = partNumber;
		return this;
	}

	public long getPartSize() {
		return partSize;
	}

	public void setPartSize(long partSize) {
		this.partSize = partSize;
	}

	public UploadPartRequest withPartSize(long partSize) {
		this.partSize = partSize;
		return this;
	}

	public java.io.InputStream getInputStream() {
		return inputStream;
	}

	public void setInputStream(java.io.InputStream inputStream) {
		this.inputStream = inputStream;
	}

	public UploadPartRequest withInputStream(java.io.InputStream inputStream) {
		this.inputStream = inputStream;
		return this;
	}

	public java.io.File getFile() {
		return file;
	}

	public void setFile(java.io.File file) {
		this.file = file;
	}

	public UploadPartRequest withFile(java.io.File file) {
		this.file = file;
		return this;
	}

	public long getFileOffset() {
		return fileOffset;
	}

	public void setFileOffset(long fileOffset) {
		this.fileOffset = fileOffset;
	}

	public UploadPartRequest withFileOffset(long fileOffset) {
		this.fileOffset = fileOffset;
		return this;
	}

	public boolean isLastPart() {
		return lastPart;
	}

	public void setLastPart(boolean lastPart) {
		this.lastPart = lastPart;
	}

	public UploadPartRequest withLastPart(boolean lastPart) {
		this.lastPart = lastPart;
		return this;
	}

	public String getMd5Digest() {
		return md5Digest;
	}

	public void setMd5Digest(String md5Digest) {
		this.md5Digest = md5Digest;
	}

	public UploadPartRequest withMd5Digest(String md5Digest) {
		this.md5Digest = md5Digest;
		return this;
	}

}
