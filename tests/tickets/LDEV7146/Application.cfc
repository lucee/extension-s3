/**
 * LDEV-7146: an application with the S3 setting "cache" (lifetime of the cache in seconds, from the url variable
 * "cache"), the S3 server of the tests (MinIO in the CI).
 */
component {

	this.name = "ldev7146-" & ( url.cache ?: 0 );

	env = server.system.environment;

	this.s3 = {
		accessKeyId: env.S3_CUSTOM_ACCESS_KEY_ID ?: "",
		awsSecretKey: env.S3_CUSTOM_SECRET_KEY ?: "",
		host: env.S3_CUSTOM_HOST ?: "",
		pathStyleAccess: true,
		cache: createTimeSpan( 0, 0, 0, url.cache ?: 0 )
	};
	if ( len( env.S3_CUSTOM_REGION ?: "" ) ) this.s3.defaultLocation = env.S3_CUSTOM_REGION;
	// a local server (MinIO) speaks plain HTTP, like CustomS3::settings() the scheme goes into the host
	if ( reFindNoCase( "^(localhost|127\.0\.0\.1)(:|$)", this.s3.host ) ) this.s3.host = "http://" & this.s3.host;
}
