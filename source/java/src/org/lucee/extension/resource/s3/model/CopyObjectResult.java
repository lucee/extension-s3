package org.lucee.extension.resource.s3.model;

/**
 * result of copying an object
 */
public class CopyObjectResult {

	private String eTag;
	private java.util.Date lastModifiedDate;
	private String versionId;

	public CopyObjectResult() {
	}

	public String getETag() {
		return eTag;
	}

	public void setETag(String eTag) {
		this.eTag = eTag;
	}

	public CopyObjectResult withETag(String eTag) {
		this.eTag = eTag;
		return this;
	}

	public java.util.Date getLastModifiedDate() {
		return lastModifiedDate;
	}

	public void setLastModifiedDate(java.util.Date lastModifiedDate) {
		this.lastModifiedDate = lastModifiedDate;
	}

	public CopyObjectResult withLastModifiedDate(java.util.Date lastModifiedDate) {
		this.lastModifiedDate = lastModifiedDate;
		return this;
	}

	public String getVersionId() {
		return versionId;
	}

	public void setVersionId(String versionId) {
		this.versionId = versionId;
	}

	public CopyObjectResult withVersionId(String versionId) {
		this.versionId = versionId;
		return this;
	}

}
