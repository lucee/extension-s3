package org.lucee.extension.resource.s3.model;

/**
 * SSE-C: an encryption key (base64) provided by the client
 */
public class SSECustomerKey {

	private final String key;
	private String algorithm = SSEAlgorithm.AES256.getAlgorithm();
	private String md5;

	public SSECustomerKey(String key) {
		if (key == null || key.length() == 0) throw new IllegalArgumentException("Encryption key must be specified");
		this.key = key;
	}

	public String getKey() {
		return key;
	}

	public String getAlgorithm() {
		return algorithm;
	}

	public void setAlgorithm(String algorithm) {
		this.algorithm = algorithm;
	}

	public String getMd5() {
		return md5;
	}

	public void setMd5(String md5) {
		this.md5 = md5;
	}
}
