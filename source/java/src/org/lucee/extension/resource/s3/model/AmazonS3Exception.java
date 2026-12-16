package org.lucee.extension.resource.s3.model;

import java.util.Map;

/**
 * an error response of S3 (or an S3 compatible service) with the details of the error document
 */
public class AmazonS3Exception extends AmazonServiceException {

	private static final long serialVersionUID = 1L;

	private String extendedRequestId;
	private String cloudFrontId;
	private Map<String, String> additionalDetails;
	private String errorResponseXml;
	private boolean headRequest;

	/** true when the error is the response of an HTTP HEAD request, which has no error document */
	public boolean isHeadRequest() {
		return headRequest;
	}

	public void setHeadRequest(boolean headRequest) {
		this.headRequest = headRequest;
	}

	public AmazonS3Exception(String message) {
		super(message);
	}

	public AmazonS3Exception(String message, Exception cause) {
		super(message, cause);
	}

	public String getExtendedRequestId() {
		return extendedRequestId;
	}

	public void setExtendedRequestId(String extendedRequestId) {
		this.extendedRequestId = extendedRequestId;
	}

	public String getCloudFrontId() {
		return cloudFrontId;
	}

	public void setCloudFrontId(String cloudFrontId) {
		this.cloudFrontId = cloudFrontId;
	}

	public Map<String, String> getAdditionalDetails() {
		return additionalDetails;
	}

	public void setAdditionalDetails(Map<String, String> additionalDetails) {
		this.additionalDetails = additionalDetails;
	}

	public String getErrorResponseXml() {
		return errorResponseXml;
	}

	public void setErrorResponseXml(String errorResponseXml) {
		this.errorResponseXml = errorResponseXml;
	}

	@Override
	public String getMessage() {
		return getErrorMessage() + " (Service: " + getServiceName() + "; Status Code: " + getStatusCode() + "; Error Code: " + getErrorCode() + "; Request ID: " + getRequestId()
				+ "; S3 Extended Request ID: " + getExtendedRequestId() + "; Proxy: " + getProxyHost() + ")";
	}
}
