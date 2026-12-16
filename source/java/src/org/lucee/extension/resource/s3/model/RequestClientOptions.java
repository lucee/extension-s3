package org.lucee.extension.resource.s3.model;

/**
 * client side options of a request
 */
public class RequestClientOptions {

	private int readLimit = 128 * 1024 + 1;

	public RequestClientOptions() {
	}

	public int getReadLimit() {
		return readLimit;
	}

	public void setReadLimit(int readLimit) {
		this.readLimit = readLimit;
	}

	public RequestClientOptions withReadLimit(int readLimit) {
		this.readLimit = readLimit;
		return this;
	}

}
