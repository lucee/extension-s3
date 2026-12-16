package org.lucee.extension.resource.s3.model;

/**
 * SSE-KMS with an explicit key id
 */
public class SSEAwsKeyManagementParams {

	private final String awsKmsKeyId;

	public SSEAwsKeyManagementParams() {
		this.awsKmsKeyId = null;
	}

	public SSEAwsKeyManagementParams(String awsKmsKeyId) {
		this.awsKmsKeyId = awsKmsKeyId;
	}

	public String getAwsKmsKeyId() {
		return awsKmsKeyId;
	}

	public String getEncryption() {
		return SSEAlgorithm.KMS.getAlgorithm();
	}
}
