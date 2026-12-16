package org.lucee.extension.resource.s3.model;

/**
 * server side encryption algorithms
 */
public enum SSEAlgorithm {

	AES256("AES256"),

	KMS("aws:kms");

	private final String algorithm;

	private SSEAlgorithm(String algorithm) {
		this.algorithm = algorithm;
	}

	public String getAlgorithm() {
		return algorithm;
	}

	@Override
	public String toString() {
		return algorithm;
	}

	public static SSEAlgorithm getDefault() {
		return AES256;
	}
}
