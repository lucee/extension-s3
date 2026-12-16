package org.lucee.extension.resource.s3.model;

/**
 * listing of the objects of a bucket (ListObjects, marker based)
 */
public class ListObjectsRequest {

	private String bucketName;
	private String prefix;
	private String marker;
	private String delimiter;
	private Integer maxKeys;
	private String encodingType;

	public ListObjectsRequest() {
	}

	public ListObjectsRequest(String bucketName) {
		this.bucketName = bucketName;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public ListObjectsRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public String getPrefix() {
		return prefix;
	}

	public void setPrefix(String prefix) {
		this.prefix = prefix;
	}

	public ListObjectsRequest withPrefix(String prefix) {
		this.prefix = prefix;
		return this;
	}

	public String getMarker() {
		return marker;
	}

	public void setMarker(String marker) {
		this.marker = marker;
	}

	public ListObjectsRequest withMarker(String marker) {
		this.marker = marker;
		return this;
	}

	public String getDelimiter() {
		return delimiter;
	}

	public void setDelimiter(String delimiter) {
		this.delimiter = delimiter;
	}

	public ListObjectsRequest withDelimiter(String delimiter) {
		this.delimiter = delimiter;
		return this;
	}

	public Integer getMaxKeys() {
		return maxKeys;
	}

	public void setMaxKeys(Integer maxKeys) {
		this.maxKeys = maxKeys;
	}

	public ListObjectsRequest withMaxKeys(Integer maxKeys) {
		this.maxKeys = maxKeys;
		return this;
	}

	public String getEncodingType() {
		return encodingType;
	}

	public void setEncodingType(String encodingType) {
		this.encodingType = encodingType;
	}

	public ListObjectsRequest withEncodingType(String encodingType) {
		this.encodingType = encodingType;
		return this;
	}

	public ListObjectsRequest(String bucketName, String prefix, String marker, String delimiter, Integer maxKeys) {
		this.bucketName = bucketName;
		this.prefix = prefix;
		this.marker = marker;
		this.delimiter = delimiter;
		this.maxKeys = maxKeys;
	}

	public void setMaxKeys(int maxKeys) {
		this.maxKeys = Integer.valueOf(maxKeys);
	}

}
