package org.lucee.extension.resource.s3.model;

/**
 * credentials the client signs with (explicit keys or resolved by the AWS default credentials provider chain)
 */
public interface AWSCredentials {

	String getAWSAccessKeyId();

	String getAWSSecretKey();
}
