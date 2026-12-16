package org.lucee.extension.resource.s3.model;

/**
 * the canned ACLs of S3
 */
public enum CannedAccessControlList {

	Private("private"),

	PublicRead("public-read"),

	PublicReadWrite("public-read-write"),

	AuthenticatedRead("authenticated-read"),

	LogDeliveryWrite("log-delivery-write"),

	BucketOwnerRead("bucket-owner-read"),

	BucketOwnerFullControl("bucket-owner-full-control"),

	AwsExecRead("aws-exec-read");

	private final String cannedAclHeader;

	private CannedAccessControlList(String cannedAclHeader) {
		this.cannedAclHeader = cannedAclHeader;
	}

	@Override
	public String toString() {
		return cannedAclHeader;
	}
}
