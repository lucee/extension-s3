package org.lucee.extension.resource.s3.model;

/**
 * listing of the object versions of a bucket
 */
public class ListVersionsRequest {

	private String bucketName;
	private String prefix;
	private String keyMarker;
	private String versionIdMarker;
	private String delimiter;
	private Integer maxResults;
	private String encodingType;

	public ListVersionsRequest() {
	}

	public ListVersionsRequest(String bucketName) {
		this.bucketName = bucketName;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public ListVersionsRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getPrefix() {
		return prefix;
	}

	public void setPrefix(String prefix) {
		this.prefix = prefix;
	}

	public ListVersionsRequest withPrefix(String prefix) {
		this.prefix = prefix;
		return this;
	}

	public String getKeyMarker() {
		return keyMarker;
	}

	public void setKeyMarker(String keyMarker) {
		this.keyMarker = keyMarker;
	}

	public ListVersionsRequest withKeyMarker(String keyMarker) {
		this.keyMarker = keyMarker;
		return this;
	}

	public String getVersionIdMarker() {
		return versionIdMarker;
	}

	public void setVersionIdMarker(String versionIdMarker) {
		this.versionIdMarker = versionIdMarker;
	}

	public ListVersionsRequest withVersionIdMarker(String versionIdMarker) {
		this.versionIdMarker = versionIdMarker;
		return this;
	}

	public String getDelimiter() {
		return delimiter;
	}

	public void setDelimiter(String delimiter) {
		this.delimiter = delimiter;
	}

	public ListVersionsRequest withDelimiter(String delimiter) {
		this.delimiter = delimiter;
		return this;
	}

	public Integer getMaxResults() {
		return maxResults;
	}

	public void setMaxResults(Integer maxResults) {
		this.maxResults = maxResults;
	}

	public ListVersionsRequest withMaxResults(Integer maxResults) {
		this.maxResults = maxResults;
		return this;
	}

	public String getEncodingType() {
		return encodingType;
	}

	public void setEncodingType(String encodingType) {
		this.encodingType = encodingType;
	}

	public ListVersionsRequest withEncodingType(String encodingType) {
		this.encodingType = encodingType;
		return this;
	}

}
