/**
 * LDEV-7147: the S3 configuration comes from the "cfg" url variable (JSON), every scenario runs in its own
 * application. No S3 server is needed: the host does not answer (nothing listens on port 1), the specs only
 * call functions that send no request or must fail before a request is sent.
 *
 * cfg.prefixes / prefixExclude / suffixes / exclude / defaultLocation / missingRegion: this.s3 (or this.vfs.s3 when
 * cfg.vfs is true), cfg.host (default 127.0.0.1:1), cfg.mapping: { key, defaultLocation, missingRegion, suffixes }
 * for this.vfs.s3.<key>
 */
component {

	cfg = isJSON( url.cfg ?: "" ) ? deserializeJSON( url.cfg ) : {};

	this.name = "ldev7147-" & hash( url.cfg ?: "" );

	s3 = {
		accessKeyId: "ldev7147",
		awsSecretKey: "ldev7147",
		host: cfg.host ?: "127.0.0.1:1",
		ssl: false
	};
	if ( structKeyExists( cfg, "defaultLocation" ) ) s3.defaultLocation = cfg.defaultLocation;
	if ( structKeyExists( cfg, "prefixes" ) ) s3.bucketPrefixes = cfg.prefixes;
	if ( structKeyExists( cfg, "prefixExclude" ) ) s3.bucketPrefixExclude = cfg.prefixExclude;
	if ( structKeyExists( cfg, "suffixes" ) ) s3.bucketSuffixes = cfg.suffixes;
	if ( structKeyExists( cfg, "exclude" ) ) s3.bucketSuffixExclude = cfg.exclude;
	if ( structKeyExists( cfg, "missingRegion" ) ) s3.bucketMappingMissingRegion = cfg.missingRegion;

	if ( cfg.vfs ?: false ) this.vfs.s3 = s3;
	else this.s3 = s3;

	if ( structKeyExists( cfg, "mapping" ) ) {
		m = { accessKeyId: s3.accessKeyId, awsSecretKey: s3.awsSecretKey, host: s3.host, ssl: false };
		if ( structKeyExists( cfg.mapping, "defaultLocation" ) ) m.defaultLocation = cfg.mapping.defaultLocation;
		if ( structKeyExists( cfg.mapping, "missingRegion" ) ) m.bucketMappingMissingRegion = cfg.mapping.missingRegion;
		if ( structKeyExists( cfg.mapping, "suffixes" ) ) m.bucketSuffixes = cfg.mapping.suffixes;
		this.vfs.s3[ cfg.mapping.key ] = m;
	}
}
