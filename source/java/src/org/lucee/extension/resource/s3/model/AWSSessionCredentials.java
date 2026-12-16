package org.lucee.extension.resource.s3.model;

/**
 * temporary credentials with a session token (instance or task role)
 */
public interface AWSSessionCredentials extends AWSCredentials {

	String getSessionToken();
}
