package org.lucee.extension.resource.s3.model;

/**
 * names of the HTTP headers the extension uses
 */
public interface Headers {

	String CACHE_CONTROL = "Cache-Control";
	String CONTENT_DISPOSITION = "Content-Disposition";
	String CONTENT_ENCODING = "Content-Encoding";
	String CONTENT_LENGTH = "Content-Length";
	String CONTENT_RANGE = "Content-Range";
	String CONTENT_MD5 = "Content-MD5";
	String CONTENT_TYPE = "Content-Type";
	String CONTENT_LANGUAGE = "Content-Language";
	String DATE = "Date";
	String ETAG = "ETag";
	String LAST_MODIFIED = "Last-Modified";
	String SERVER = "Server";
	String CONNECTION = "Connection";
	String EXPIRES = "Expires";

	String S3_USER_METADATA_PREFIX = "x-amz-meta-";
	String S3_VERSION_ID = "x-amz-version-id";
	String STORAGE_CLASS = "x-amz-storage-class";
	String REDIRECT_LOCATION = "x-amz-website-redirect-location";
	String SERVER_SIDE_ENCRYPTION = "x-amz-server-side-encryption";
	String SERVER_SIDE_ENCRYPTION_AWS_KMS_KEYID = "x-amz-server-side-encryption-aws-kms-key-id";
	String SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED = "x-amz-server-side-encryption-bucket-key-enabled";
	String SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM = "x-amz-server-side-encryption-customer-algorithm";
	String SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY = "x-amz-server-side-encryption-customer-key";
	String SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5 = "x-amz-server-side-encryption-customer-key-MD5";
	String REQUEST_ID = "x-amz-request-id";
	String EXTENDED_REQUEST_ID = "x-amz-id-2";
	String CLOUD_FRONT_ID = "X-Amz-Cf-Id";
	String EXPIRATION = "x-amz-expiration";
	String RESTORE = "x-amz-restore";
	String REQUESTER_CHARGED_HEADER = "x-amz-request-charged";
	String S3_PARTS_COUNT = "x-amz-mp-parts-count";
	String S3_BUCKET_REGION = "x-amz-bucket-region";
}
