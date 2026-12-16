package org.lucee.extension.resource.s3.model;

/**
 * part number and ETag of an uploaded part
 */
public class PartETag {

	private int partNumber;
	private String eTag;

	public PartETag(int partNumber, String eTag) {
		this.partNumber = partNumber;
		this.eTag = eTag;
	}

	public int getPartNumber() {
		return partNumber;
	}

	public void setPartNumber(int partNumber) {
		this.partNumber = partNumber;
	}

	public PartETag withPartNumber(int partNumber) {
		this.partNumber = partNumber;
		return this;
	}

	public String getETag() {
		return eTag;
	}

	public void setETag(String eTag) {
		this.eTag = eTag;
	}

	public PartETag withETag(String eTag) {
		this.eTag = eTag;
		return this;
	}

}
