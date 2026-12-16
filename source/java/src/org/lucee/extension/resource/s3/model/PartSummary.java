package org.lucee.extension.resource.s3.model;

/**
 * an uploaded part
 */
public class PartSummary {

	private int partNumber;
	private java.util.Date lastModified;
	private String eTag;
	private long size;

	public PartSummary() {
	}

	public int getPartNumber() {
		return partNumber;
	}

	public void setPartNumber(int partNumber) {
		this.partNumber = partNumber;
	}

	public PartSummary withPartNumber(int partNumber) {
		this.partNumber = partNumber;
		return this;
	}

	public java.util.Date getLastModified() {
		return lastModified;
	}

	public void setLastModified(java.util.Date lastModified) {
		this.lastModified = lastModified;
	}

	public PartSummary withLastModified(java.util.Date lastModified) {
		this.lastModified = lastModified;
		return this;
	}

	public String getETag() {
		return eTag;
	}

	public void setETag(String eTag) {
		this.eTag = eTag;
	}

	public PartSummary withETag(String eTag) {
		this.eTag = eTag;
		return this;
	}

	public long getSize() {
		return size;
	}

	public void setSize(long size) {
		this.size = size;
	}

	public PartSummary withSize(long size) {
		this.size = size;
		return this;
	}

}
