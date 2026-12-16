package org.lucee.extension.resource.s3.model;

/**
 * result of copying a part
 */
public class CopyPartResult {

	private int partNumber;
	private String eTag;
	private java.util.Date lastModifiedDate;

	public CopyPartResult() {
	}

	public int getPartNumber() {
		return partNumber;
	}

	public void setPartNumber(int partNumber) {
		this.partNumber = partNumber;
	}

	public CopyPartResult withPartNumber(int partNumber) {
		this.partNumber = partNumber;
		return this;
	}

	public String getETag() {
		return eTag;
	}

	public void setETag(String eTag) {
		this.eTag = eTag;
	}

	public CopyPartResult withETag(String eTag) {
		this.eTag = eTag;
		return this;
	}

	public java.util.Date getLastModifiedDate() {
		return lastModifiedDate;
	}

	public void setLastModifiedDate(java.util.Date lastModifiedDate) {
		this.lastModifiedDate = lastModifiedDate;
	}

	public CopyPartResult withLastModifiedDate(java.util.Date lastModifiedDate) {
		this.lastModifiedDate = lastModifiedDate;
		return this;
	}

	public PartETag getPartETag() {
		return new PartETag(partNumber, eTag);
	}

}
