package org.lucee.extension.resource.s3.model;

/**
 * result of writing an object
 */
public class PutObjectResult {

	private String eTag;
	private String versionId;
	private ObjectMetadata metadata;

	public PutObjectResult() {
	}

	public String getETag() {
		return eTag;
	}

	public void setETag(String eTag) {
		this.eTag = eTag;
	}

	public PutObjectResult withETag(String eTag) {
		this.eTag = eTag;
		return this;
	}

	public String getVersionId() {
		return versionId;
	}

	public void setVersionId(String versionId) {
		this.versionId = versionId;
	}

	public PutObjectResult withVersionId(String versionId) {
		this.versionId = versionId;
		return this;
	}

	public ObjectMetadata getMetadata() {
		return metadata;
	}

	public void setMetadata(ObjectMetadata metadata) {
		this.metadata = metadata;
	}

	public PutObjectResult withMetadata(ObjectMetadata metadata) {
		this.metadata = metadata;
		return this;
	}

}
