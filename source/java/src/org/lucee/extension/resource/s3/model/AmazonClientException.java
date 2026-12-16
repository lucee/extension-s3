package org.lucee.extension.resource.s3.model;

/**
 * base of all exceptions of the client layer of the extension (the AWS SDK v2 exceptions are translated into these)
 */
public class AmazonClientException extends RuntimeException {

	private static final long serialVersionUID = 1L;

	public AmazonClientException(String message) {
		super(message);
	}

	public AmazonClientException(String message, Throwable t) {
		super(message, t);
	}

	public AmazonClientException(Throwable t) {
		super(t);
	}
}
