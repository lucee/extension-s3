/**
 * LDEV-7142: the S3 configuration comes from the "cfg" url variable (JSON), every scenario runs in its own
 * application. No S3 server is needed: s3GeneratePostPolicy sends no request when the region is known (custom host,
 * or defaultLocation for AWS).
 *
 * cfg.host (default 127.0.0.1:1, "" for AWS), cfg.ssl, cfg.defaultLocation, cfg.prefixes, cfg.suffixes, cfg.pathStyleAccess,
 * cfg.chain (true: no keys, the AWS default credentials chain is used)
 */
component {

	cfg = isJSON( url.cfg ?: "" ) ? deserializeJSON( url.cfg ) : {};

	this.name = "ldev7142-" & hash( url.cfg ?: "" );

	s3 = {};
	if ( !( cfg.chain ?: false ) ) {
		s3.accessKeyId = "AKIDLDEV7142";
		s3.awsSecretKey = "ldev7142/secret+key";
	}
	host = cfg.host ?: "127.0.0.1:1";
	if ( len( host ) ) s3.host = host;
	if ( structKeyExists( cfg, "ssl" ) ) s3.ssl = cfg.ssl;
	else if ( len( host ) ) s3.ssl = false;
	if ( structKeyExists( cfg, "defaultLocation" ) ) s3.defaultLocation = cfg.defaultLocation;
	if ( structKeyExists( cfg, "prefixes" ) ) s3.bucketPrefixes = cfg.prefixes;
	if ( structKeyExists( cfg, "suffixes" ) ) s3.bucketSuffixes = cfg.suffixes;
	if ( structKeyExists( cfg, "pathStyleAccess" ) ) s3.pathStyleAccess = cfg.pathStyleAccess;
	this.s3 = s3;
}
