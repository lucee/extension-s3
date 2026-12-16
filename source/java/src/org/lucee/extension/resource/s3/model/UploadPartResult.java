package org.lucee.extension.resource.s3.model;

/**
 * result of uploading one part
 */
public class UploadPartResult {

	private int partNumber;
	private String eTag;

	public UploadPartResult() {
	}

	public int getPartNumber() {
		return partNumber;
	}

	public void setPartNumber(int partNumber) {
		this.partNumber = partNumber;
	}

	public UploadPartResult withPartNumber(int partNumber) {
		this.partNumber = partNumber;
		return this;
	}

	public String getETag() {
		return eTag;
	}

	public void setETag(String eTag) {
		this.eTag = eTag;
	}

	public UploadPartResult withETag(String eTag) {
		this.eTag = eTag;
		return this;
	}

	public PartETag getPartETag() {
		return new PartETag(partNumber, eTag);
	}

}
