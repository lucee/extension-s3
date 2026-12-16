package org.lucee.extension.resource.s3.model;

import java.util.ArrayList;
import java.util.List;

/**
 * one page of a version listing
 */
public class VersionListing {

	private List<S3VersionSummary> versionSummaries = new ArrayList<S3VersionSummary>();
	private List<String> commonPrefixes = new ArrayList<String>();
	private String bucketName;
	private String nextKeyMarker;
	private String nextVersionIdMarker;
	private boolean isTruncated;
	private String prefix;
	private String keyMarker;
	private String versionIdMarker;
	private int maxKeys;
	private String delimiter;
	private String encodingType;

	public List<S3VersionSummary> getVersionSummaries() {
		return versionSummaries;
	}

	public void setVersionSummaries(List<S3VersionSummary> versionSummaries) {
		this.versionSummaries = versionSummaries;
	}

	public List<String> getCommonPrefixes() {
		return commonPrefixes;
	}

	public void setCommonPrefixes(List<String> commonPrefixes) {
		this.commonPrefixes = commonPrefixes;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public String getNextKeyMarker() {
		return nextKeyMarker;
	}

	public void setNextKeyMarker(String nextKeyMarker) {
		this.nextKeyMarker = nextKeyMarker;
	}

	public String getNextVersionIdMarker() {
		return nextVersionIdMarker;
	}

	public void setNextVersionIdMarker(String nextVersionIdMarker) {
		this.nextVersionIdMarker = nextVersionIdMarker;
	}

	public boolean isTruncated() {
		return isTruncated;
	}

	public void setTruncated(boolean isTruncated) {
		this.isTruncated = isTruncated;
	}

	public String getPrefix() {
		return prefix;
	}

	public void setPrefix(String prefix) {
		this.prefix = prefix;
	}

	public String getKeyMarker() {
		return keyMarker;
	}

	public void setKeyMarker(String keyMarker) {
		this.keyMarker = keyMarker;
	}

	public String getVersionIdMarker() {
		return versionIdMarker;
	}

	public void setVersionIdMarker(String versionIdMarker) {
		this.versionIdMarker = versionIdMarker;
	}

	public int getMaxKeys() {
		return maxKeys;
	}

	public void setMaxKeys(int maxKeys) {
		this.maxKeys = maxKeys;
	}

	public String getDelimiter() {
		return delimiter;
	}

	public void setDelimiter(String delimiter) {
		this.delimiter = delimiter;
	}

	public String getEncodingType() {
		return encodingType;
	}

	public void setEncodingType(String encodingType) {
		this.encodingType = encodingType;
	}
}
