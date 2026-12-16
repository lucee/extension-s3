package org.lucee.extension.resource.s3.model;

/**
 * receiver of a grant of an access control list
 */
public interface Grantee {

	/** "id", "uri" or "emailAddress" */
	String getTypeIdentifier();

	String getIdentifier();

	void setIdentifier(String id);
}
