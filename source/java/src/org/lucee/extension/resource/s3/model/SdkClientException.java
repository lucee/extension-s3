package org.lucee.extension.resource.s3.model;

/**
 * an error on the client side, no (valid) response of the service: connection, timeout, credentials, ...
 */
public class SdkClientException extends AmazonClientException {

	private static final long serialVersionUID = 1L;

	public SdkClientException(String message) {
		super(message);
	}

	public SdkClientException(String message, Throwable t) {
		super(message, t);
	}

	public SdkClientException(Throwable t) {
		super(t);
	}
}
