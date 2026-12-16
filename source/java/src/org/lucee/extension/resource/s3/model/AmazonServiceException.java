package org.lucee.extension.resource.s3.model;

/**
 * an error response of the service
 */
public class AmazonServiceException extends SdkClientException {

	private static final long serialVersionUID = 1L;

	private String requestId;
	private String errorCode;
	private String errorMessage;
	private int statusCode;
	private String serviceName = "Amazon S3";
	private String proxyHost;

	public AmazonServiceException(String errorMessage) {
		super((String) null);
		this.errorMessage = errorMessage;
	}

	public AmazonServiceException(String errorMessage, Exception cause) {
		super(null, cause);
		this.errorMessage = errorMessage;
	}

	public String getRequestId() {
		return requestId;
	}

	public void setRequestId(String requestId) {
		this.requestId = requestId;
	}

	public String getErrorCode() {
		return errorCode;
	}

	public void setErrorCode(String errorCode) {
		this.errorCode = errorCode;
	}

	public String getErrorMessage() {
		return errorMessage;
	}

	public void setErrorMessage(String errorMessage) {
		this.errorMessage = errorMessage;
	}

	public int getStatusCode() {
		return statusCode;
	}

	public void setStatusCode(int statusCode) {
		this.statusCode = statusCode;
	}

	public String getServiceName() {
		return serviceName;
	}

	public void setServiceName(String serviceName) {
		this.serviceName = serviceName;
	}

	public String getProxyHost() {
		return proxyHost;
	}

	public void setProxyHost(String proxyHost) {
		this.proxyHost = proxyHost;
	}

	@Override
	public String getMessage() {
		return getErrorMessage() + " (Service: " + getServiceName() + "; Status Code: " + getStatusCode() + "; Error Code: " + getErrorCode() + "; Request ID: " + getRequestId()
				+ "; Proxy: " + getProxyHost() + ")";
	}
}
