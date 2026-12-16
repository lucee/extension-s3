package org.lucee.extension.resource.s3.model;

/**
 * copies a byte range of an object as a part of a multipart upload
 */
public class CopyPartRequest {

	private String sourceBucketName;
	private String sourceKey;
	private String sourceVersionId;
	private String destinationBucketName;
	private String destinationKey;
	private String uploadId;
	private int partNumber;
	private Long firstByte;
	private Long lastByte;
	private String matchingETagConstraint;

	public CopyPartRequest() {
	}

	public String getSourceBucketName() {
		return sourceBucketName;
	}

	public void setSourceBucketName(String sourceBucketName) {
		this.sourceBucketName = sourceBucketName;
	}

	public CopyPartRequest withSourceBucketName(String sourceBucketName) {
		this.sourceBucketName = sourceBucketName;
		return this;
	}

	public String getSourceKey() {
		return sourceKey;
	}

	public void setSourceKey(String sourceKey) {
		this.sourceKey = sourceKey;
	}

	public CopyPartRequest withSourceKey(String sourceKey) {
		this.sourceKey = sourceKey;
		return this;
	}

	public String getSourceVersionId() {
		return sourceVersionId;
	}

	public void setSourceVersionId(String sourceVersionId) {
		this.sourceVersionId = sourceVersionId;
	}

	public CopyPartRequest withSourceVersionId(String sourceVersionId) {
		this.sourceVersionId = sourceVersionId;
		return this;
	}

	public String getDestinationBucketName() {
		return destinationBucketName;
	}

	public void setDestinationBucketName(String destinationBucketName) {
		this.destinationBucketName = destinationBucketName;
	}

	public CopyPartRequest withDestinationBucketName(String destinationBucketName) {
		this.destinationBucketName = destinationBucketName;
		return this;
	}

	public String getDestinationKey() {
		return destinationKey;
	}

	public void setDestinationKey(String destinationKey) {
		this.destinationKey = destinationKey;
	}

	public CopyPartRequest withDestinationKey(String destinationKey) {
		this.destinationKey = destinationKey;
		return this;
	}

	public String getUploadId() {
		return uploadId;
	}

	public void setUploadId(String uploadId) {
		this.uploadId = uploadId;
	}

	public CopyPartRequest withUploadId(String uploadId) {
		this.uploadId = uploadId;
		return this;
	}

	public int getPartNumber() {
		return partNumber;
	}

	public void setPartNumber(int partNumber) {
		this.partNumber = partNumber;
	}

	public CopyPartRequest withPartNumber(int partNumber) {
		this.partNumber = partNumber;
		return this;
	}

	public Long getFirstByte() {
		return firstByte;
	}

	public void setFirstByte(Long firstByte) {
		this.firstByte = firstByte;
	}

	public CopyPartRequest withFirstByte(Long firstByte) {
		this.firstByte = firstByte;
		return this;
	}

	public Long getLastByte() {
		return lastByte;
	}

	public void setLastByte(Long lastByte) {
		this.lastByte = lastByte;
	}

	public CopyPartRequest withLastByte(Long lastByte) {
		this.lastByte = lastByte;
		return this;
	}

	public String getMatchingETagConstraint() {
		return matchingETagConstraint;
	}

	public void setMatchingETagConstraint(String matchingETagConstraint) {
		this.matchingETagConstraint = matchingETagConstraint;
	}

	public CopyPartRequest withMatchingETagConstraint(String matchingETagConstraint) {
		this.matchingETagConstraint = matchingETagConstraint;
		return this;
	}

	public CopyPartRequest withFirstByte(long firstByte) {
		this.firstByte = Long.valueOf(firstByte);
		return this;
	}

	public CopyPartRequest withLastByte(long lastByte) {
		this.lastByte = Long.valueOf(lastByte);
		return this;
	}

}
