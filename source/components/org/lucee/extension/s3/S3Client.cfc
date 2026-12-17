/**
 * aws-cfml compatible S3 client (drop-in replacement for the S3 service of aws-cfml 1.36.1,
 * https://github.com/jcberquist/aws-cfml, services/s3.cfc), shipped with the Lucee S3 extension (LDEV-7168).
 *
 *     s3 = new org.lucee.extension.s3.S3Client( awsKey = "...", awsSecretKey = "...", defaultRegion = "us-east-1" );
 *     s3 = new org.lucee.extension.s3.S3Client( defaultRegion = "eu-central-1" ); // AWS default credential chain
 *
 * Method names, argument names, defaults and the response struct follow aws-cfml (MIT licensed, Copyright (c)
 * 2015-2018 John Berquist), which this component is modelled on. The requests are signed with the SigV4 signer of the
 * AWS SDK v2 and sent with the SDK's HTTP client of the extension (internal function S3FacadeCall).
 *
 * Differences to aws-cfml (all additive):
 * - without awsKey/awsSecretKey the AWS default credential chain is used (never this.s3 or LUCEE_S3_* settings)
 * - S3 errors never throw; every error response has error.Code, error.Message and data.Code (also for HEAD requests)
 * - optional errorListener, presignCredentials, defaultCharset and a Charset argument for getObject
 * - a bucket may contain a path ("my-bucket/reports/2026"), the path is put in front of the object keys
 * - a custom host (MinIO, ...) is addressed path style (http(s)://host/bucket/key)
 * - listBucketV2: Marker is sent as start-after
 */
component {

	variables.service = "s3";

	public any function init(
		string awsKey = "",
		string awsSecretKey = "",
		string defaultRegion = "",
		string host = "",
		boolean useSSL = true,
		string defaultCharset = "",
		any errorListener,
		struct presignCredentials = {},
		struct httpProxy = {},
		string accessKey = "",
		string secretKey = "",
		string region = ""
	) {
		if ( !len( arguments.awsKey ) ) arguments.awsKey = arguments.accessKey;
		if ( !len( arguments.awsSecretKey ) ) arguments.awsSecretKey = arguments.secretKey;
		if ( !len( arguments.defaultRegion ) ) arguments.defaultRegion = arguments.region;
		if ( len( arguments.awsKey ) != 0 && len( arguments.awsSecretKey ) == 0 || len( arguments.awsKey ) == 0 && len( arguments.awsSecretKey ) != 0 ) {
			throw( type = "application", message = "S3Client: awsKey and awsSecretKey must be given together (or both left empty to use the AWS default credential chain)." );
		}
		variables.credentials = { awsKey: trim( arguments.awsKey ), awsSecretKey: trim( arguments.awsSecretKey ), token: "" };
		variables.defaultRegion = len( trim( arguments.defaultRegion ) ) ? trim( arguments.defaultRegion ) : S3FacadeCall( "region" );

		var h = trim( arguments.host );
		var ssl = arguments.useSSL;
		if ( reFindNoCase( "^https://", h ) ) h = mid( h, 9, len( h ) );
		else if ( reFindNoCase( "^http://", h ) ) {
			h = mid( h, 8, len( h ) );
			ssl = false;
		}
		h = reReplace( h, "/+$", "" );
		variables.host = h;
		variables.useSSL = ssl;
		variables.settings = { host: h, useSSL: ssl };
		variables.defaultCharset = trim( arguments.defaultCharset );
		if ( !isNull( arguments.errorListener ) ) variables.errorListener = arguments.errorListener;

		variables.presignCredentials = {};
		if ( !structIsEmpty( arguments.presignCredentials ) ) {
			var pc = normalizeCredentials( arguments.presignCredentials );
			if ( !len( pc.awsKey ) || !len( pc.awsSecretKey ) ) {
				throw( type = "application", message = "S3Client: presignCredentials needs accessKey and secretKey." );
			}
			variables.presignCredentials = pc;
		}

		if ( !structIsEmpty( arguments.httpProxy ) && len( arguments.httpProxy.server ?: "" ) ) {
			writeLog( type = "warning", log = "application", text = "S3Client: the argument httpProxy is accepted for compatibility with aws-cfml, but not supported; requests are sent without the proxy." );
		}
		return this;
	}

	/**
	 * Returns a list of all buckets owned by the authenticated sender of the request
	 */
	public any function listBuckets() {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var apiResponse = apiCall( requestSettings, "listBuckets" );
		if ( apiResponse.statusCode == 200 ) {
			apiResponse[ "data" ] = parseXmlDocument( apiResponse.rawData );
		}
		return apiResponse;
	}

	/**
	 * Returns some or all (up to 1000) of the objects in a bucket (ListObjects V1)
	 */
	public any function listBucket(
		required string Bucket,
		string Delimiter = "",
		string EncodingType = "",
		string Marker = "",
		numeric MaxKeys = 0,
		string Prefix = ""
	) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		arguments.Prefix = prefixed( requestSettings, arguments.Prefix );
		var queryParams = {};
		for ( var name in [ "Delimiter", "EncodingType", "Marker", "Prefix" ] ) {
			if ( len( arguments[ name ] ) ) queryParams[ parseKey( name ) ] = arguments[ name ];
		}
		if ( arguments.MaxKeys ) queryParams[ parseKey( "MaxKeys" ) ] = arguments.MaxKeys;

		var apiResponse = apiCall( requestSettings, "listBucket", "GET", "/", queryParams );
		if ( apiResponse.statusCode == 200 ) {
			apiResponse[ "data" ] = parseXmlDocument( apiResponse.rawData );
			if ( apiResponse.data.keyExists( "Contents" ) && !isArray( apiResponse.data.Contents ) ) {
				apiResponse.data.Contents = [ apiResponse.data.Contents ];
			}
		}
		return apiResponse;
	}

	/**
	 * Returns some or all (up to 1000) of the objects in a bucket (ListObjects V2), pass the returned
	 * NextContinuationToken as ContinuationToken to get the next page
	 */
	public any function listBucketV2(
		required string Bucket,
		string Delimiter = "",
		string EncodingType = "",
		string Marker = "",
		numeric MaxKeys = 0,
		string Prefix = "",
		string ContinuationToken = ""
	) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		arguments.Prefix = prefixed( requestSettings, arguments.Prefix );
		var queryParams = { "list-type": 2 };
		for ( var name in [ "Delimiter", "EncodingType", "Prefix", "ContinuationToken" ] ) {
			if ( len( arguments[ name ] ) ) queryParams[ parseKey( name ) ] = arguments[ name ];
		}
		// ListObjectsV2 has no marker, the key to start after is "start-after"
		if ( len( arguments.Marker ) ) queryParams[ "start-after" ] = arguments.Marker;
		if ( arguments.MaxKeys ) queryParams[ parseKey( "MaxKeys" ) ] = arguments.MaxKeys;

		var apiResponse = apiCall( requestSettings, "listBucketV2", "GET", "/", queryParams );
		if ( apiResponse.statusCode == 200 ) {
			apiResponse[ "data" ] = parseXmlDocument( apiResponse.rawData );
			if ( apiResponse.data.keyExists( "Contents" ) && !isArray( apiResponse.data.Contents ) ) {
				apiResponse.data.Contents = [ apiResponse.data.Contents ];
			}
		}
		return apiResponse;
	}

	/**
	 * Determines whether a bucket exists and you have permission to access it (HEAD bucket)
	 */
	public any function getBucketAccess( required string Bucket ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		return apiCall( requestSettings, "getBucketAccess", "HEAD" );
	}

	/**
	 * Returns the website configuration of a bucket
	 */
	public any function getBucketWebsite( required string Bucket ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var apiResponse = apiCall( requestSettings, "getBucketWebsite", "GET", "/", { "website": "" } );
		if ( apiResponse.statusCode == 200 ) {
			apiResponse[ "data" ] = parseXmlDocument( apiResponse.rawData );
		}
		return apiResponse;
	}

	/**
	 * Sets the website configuration of a bucket
	 * @WebsiteConfiguration the WebsiteConfiguration XML document
	 */
	public any function putBucketWebsite( required string Bucket, required string WebsiteConfiguration ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		return apiCall( requestSettings, "putBucketWebsite", "PUT", "/", { "website": "" }, {}, arguments.WebsiteConfiguration );
	}

	/**
	 * Returns a bucket setting
	 * @Setting one of acl, cors, lifecycle, location, logging, notification, policy, tagging, requestPayment, versioning, website
	 */
	public any function getBucketSetting( required string Bucket, required string Setting ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var validSettings = [ "acl", "cors", "lifecycle", "location", "logging", "notification", "policy", "tagging", "requestPayment", "versioning", "website" ];
		var returnedXmlElement = [
			"AccessControlPolicy",
			"CORSConfiguration",
			"LifecycleConfiguration",
			"LocationConstraint",
			"BucketLoggingStatus",
			"NotificationConfiguration",
			"",
			"Tagging",
			"RequestPaymentConfiguration",
			"VersioningConfiguration",
			"WebsiteConfiguration"
		];
		var typeIndex = validSettings.findNoCase( arguments.Setting );
		if ( !typeIndex ) {
			throw( "Invalid setting specified. Valid options are: #validSettings.toList( ', ' )#" );
		}
		var apiResponse = apiCall( requestSettings, "getBucketSetting", "GET", "/", { "#validSettings[ typeIndex ]#": "" } );
		if ( apiResponse.statusCode == 200 ) {
			if ( arguments.Setting != "policy" ) {
				apiResponse[ "data" ] = parseXmlElement( apiResponse.rawData, returnedXmlElement[ typeIndex ] );
			}
			else {
				apiResponse[ "data" ] = deserializeJSON( apiResponse.rawData );
			}
		}
		return apiResponse;
	}

	/**
	 * Returns metadata about all versions of the objects in a bucket
	 */
	public any function listBucketObjectVersions(
		required string Bucket,
		string Delimiter = "",
		string EncodingType = "",
		string KeyMarker = "",
		numeric MaxKeys = 0,
		string Prefix = "",
		string VersionIdMarker = ""
	) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		arguments.Prefix = prefixed( requestSettings, arguments.Prefix );
		var queryParams = { "versions": "" };
		for ( var name in [ "Delimiter", "EncodingType", "KeyMarker", "Prefix", "VersionIdMarker" ] ) {
			if ( len( arguments[ name ] ) ) queryParams[ parseKey( name ) ] = arguments[ name ];
		}
		if ( arguments.MaxKeys ) queryParams[ parseKey( "MaxKeys" ) ] = arguments.MaxKeys;
		var apiResponse = apiCall( requestSettings, "listBucketObjectVersions", "GET", "/", queryParams );
		if ( apiResponse.statusCode == 200 ) {
			apiResponse[ "data" ] = parseXmlDocument( apiResponse.rawData );
		}
		return apiResponse;
	}

	/**
	 * Lists the in-progress multipart uploads of a bucket
	 */
	public any function listMultipartUploads(
		required string Bucket,
		string Delimiter = "",
		string EncodingType = "",
		string KeyMarker = "",
		numeric MaxUploads = 0,
		string Prefix = "",
		string UploadIdMarker = ""
	) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		arguments.Prefix = prefixed( requestSettings, arguments.Prefix );
		var queryParams = { "uploads": "" };
		for ( var name in [ "Delimiter", "EncodingType", "KeyMarker", "Prefix", "UploadIdMarker" ] ) {
			if ( len( arguments[ name ] ) ) queryParams[ parseKey( name ) ] = arguments[ name ];
		}
		if ( arguments.MaxUploads ) queryParams[ parseKey( "MaxUploads" ) ] = arguments.MaxUploads;
		var apiResponse = apiCall( requestSettings, "listMultipartUploads", "GET", "/", queryParams );
		if ( apiResponse.statusCode == 200 ) {
			apiResponse[ "data" ] = parseXmlDocument( apiResponse.rawData );
		}
		return apiResponse;
	}

	/**
	 * Initiates a multipart upload, data.UploadId is the upload id
	 */
	public any function createMultipartUpload( required string Bucket, required string Key ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var apiResponse = apiCall( requestSettings, "createMultipartUpload", "POST", "/" & arguments.Key, { "uploads": "" } );
		if ( apiResponse.statusCode == 200 ) {
			apiResponse[ "data" ] = parseXmlDocument( apiResponse.rawData );
		}
		return apiResponse;
	}

	/**
	 * Uploads a part of a multipart upload, the ETag response header is needed for completeMultipartUpload
	 */
	public any function putPart(
		required string Bucket,
		required string Key,
		required string UploadId,
		required numeric PartNumber,
		required any body
	) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var queryParams = { "partNumber": arguments.PartNumber, "uploadId": arguments.UploadId };
		return apiCall( requestSettings, "putPart", "PUT", "/" & arguments.Key, queryParams, {}, arguments.body );
	}

	/**
	 * Completes a multipart upload
	 * @Parts array of structs with the keys PartNumber and ETag
	 */
	public any function completeMultipartUpload(
		required string Bucket,
		required string Key,
		required string UploadId,
		required array Parts
	) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var payload = getPartsPayload( arguments.Parts );
		return apiCall( requestSettings, "completeMultipartUpload", "POST", "/" & arguments.Key, { "uploadId": arguments.UploadId }, {}, payload );
	}

	/**
	 * Presigned URL (without scheme) to upload a part of a multipart upload with PUT
	 */
	public string function generatePresignedURLForPart(
		required string Bucket,
		required string Key,
		required numeric partNumber,
		required string uploadId,
		numeric Expires = 300,
		string VersionId = ""
	) {
		if ( len( arguments.VersionId ) ) {
			throw( type = "application", message = "S3Client: VersionId cannot be combined with uploadId when presigning a part upload." );
		}
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var queryParams = { "partNumber": arguments.partNumber, "uploadId": arguments.uploadId };
		return presign( requestSettings, "PUT", "/" & arguments.Key, queryParams, arguments.Expires );
	}

	/**
	 * Creates a bucket
	 */
	public any function createBucket( required string Bucket, string Acl = "", string Location = "" ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var headers = {};
		var payload = "";
		if ( len( arguments.Acl ) ) headers[ "X-Amz-Acl" ] = arguments.Acl;
		if ( len( arguments.Location ) && arguments.Location != "us-east-1" ) {
			payload = '<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>#xmlEncode( arguments.Location )#</LocationConstraint></CreateBucketConfiguration>';
		}
		return apiCall( requestSettings, "createBucket", "PUT", "/", {}, headers, payload );
	}

	/**
	 * Deletes an (empty) bucket
	 */
	public any function deleteBucket( required string Bucket ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		return apiCall( requestSettings, "deleteBucket", "DELETE", "/" );
	}

	/**
	 * Retrieves an object. rawData is text for text content types and binary otherwise (like cfhttp), or text in the
	 * given Charset (or the defaultCharset of the constructor)
	 * @Charset optional (not in aws-cfml), return the body as text in this charset
	 */
	public any function getObject( required string Bucket, required string ObjectKey, string VersionId = "", string Charset = "" ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var queryParams = {};
		if ( len( arguments.VersionId ) ) queryParams[ "versionId" ] = arguments.VersionId;
		var cs = len( arguments.Charset ) ? arguments.Charset : variables.defaultCharset;
		return apiCall( requestSettings, "getObject", "GET", "/" & arguments.ObjectKey, queryParams, {}, "", 0, cs );
	}

	/**
	 * Returns the tag set of an object
	 */
	public any function getObjectTagging( required string Bucket, required string ObjectKey, string VersionId = "" ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var queryParams = { "tagging": "" };
		if ( len( arguments.VersionId ) ) queryParams[ "versionId" ] = arguments.VersionId;
		var apiResponse = apiCall( requestSettings, "getObjectTagging", "GET", "/" & arguments.ObjectKey, queryParams );
		if ( apiResponse.statusCode == 200 ) {
			apiResponse[ "data" ] = parseXmlDocument( apiResponse.rawData );
		}
		return apiResponse;
	}

	/**
	 * Sets the tag set of an object
	 * @TaggingConfiguration the Tagging XML document
	 */
	public any function putObjectTagging(
		required string Bucket,
		required string ObjectKey,
		required string TaggingConfiguration,
		string VersionId = ""
	) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var queryParams = { "tagging": "" };
		if ( len( arguments.VersionId ) ) queryParams[ "versionId" ] = arguments.VersionId;
		var headers = { "Content-MD5": md5Base64( charsetDecode( arguments.TaggingConfiguration, "utf-8" ) ) };
		return apiCall( requestSettings, "putObjectTagging", "PUT", "/" & arguments.ObjectKey, queryParams, headers, arguments.TaggingConfiguration );
	}

	/**
	 * Removes the tag set of an object
	 */
	public any function deleteObjectTagging( required string Bucket, required string ObjectKey, string VersionId = "" ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var queryParams = { "tagging": "" };
		if ( len( arguments.VersionId ) ) queryParams[ "versionId" ] = arguments.VersionId;
		return apiCall( requestSettings, "deleteObjectTagging", "DELETE", "/" & arguments.ObjectKey, queryParams );
	}

	/**
	 * Returns the metadata of an object (HEAD object, one request, needs s3:GetObject only)
	 */
	public any function getObjectMetadata( required string Bucket, required string ObjectKey, string VersionId = "" ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var queryParams = {};
		if ( len( arguments.VersionId ) ) queryParams[ "versionId" ] = arguments.VersionId;
		return apiCall( requestSettings, "getObjectMetadata", "HEAD", "/" & arguments.ObjectKey, queryParams );
	}

	/**
	 * Returns the access control list of an object
	 */
	public any function getObjectAcl( required string Bucket, required string ObjectKey, string VersionId = "" ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var queryParams = { "acl": "" };
		if ( len( arguments.VersionId ) ) queryParams[ "versionId" ] = arguments.VersionId;
		var apiResponse = apiCall( requestSettings, "getObjectAcl", "GET", "/" & arguments.ObjectKey, queryParams );
		if ( apiResponse.statusCode == 200 ) {
			apiResponse[ "data" ] = parseXmlDocument( apiResponse.rawData );
		}
		return apiResponse;
	}

	/**
	 * Presigned URL (without scheme, prepend "https://"), signed with presignCredentials when set
	 * @Expires validity in seconds
	 * @queryParams additional query parameters, like response-content-disposition (alias: params)
	 * @method HTTP method the URL is signed for (not in aws-cfml), default GET
	 */
	public string function generatePresignedURL(
		required string Bucket,
		required string ObjectKey,
		numeric Expires = 300,
		string VersionId = "",
		struct queryParams = {},
		struct params,
		string method = "GET"
	) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var qp = duplicate( arguments.queryParams );
		if ( !isNull( arguments.params ) ) structAppend( qp, arguments.params, true );
		if ( len( arguments.VersionId ) ) qp[ "versionId" ] = arguments.VersionId;
		return presign( requestSettings, arguments.method, "/" & arguments.ObjectKey, qp, arguments.Expires );
	}

	/**
	 * Adds an object to a bucket. String content is sent as UTF-8 (or in the defaultCharset of the constructor)
	 * @timeout seconds, 0 = no timeout of the call
	 */
	public any function putObject(
		required string Bucket,
		required string ObjectKey,
		required any FileContent,
		string Acl = "",
		string CacheControl = "",
		string ContentDisposition = "",
		string ContentEncoding = "",
		string ContentType = "",
		string Expires = "",
		struct Metadata = {},
		string StorageClass = "",
		string WebsiteRedirectLocation = "",
		numeric timeout = 0
	) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var content = toBytes( arguments.FileContent, len( variables.defaultCharset ) ? variables.defaultCharset : "utf-8" );
		var headers = {};
		headers[ "Content-MD5" ] = md5Base64( content );
		for ( var name in [ "CacheControl", "ContentDisposition", "ContentEncoding", "ContentType", "Expires" ] ) {
			if ( len( arguments[ name ] ) ) headers[ parseKey( name ) ] = arguments[ name ];
		}
		for ( var amzName in [ "Acl", "StorageClass", "WebsiteRedirectLocation" ] ) {
			if ( len( arguments[ amzName ] ) ) headers[ "X-Amz-" & parseKey( amzName ) ] = arguments[ amzName ];
		}
		for ( var metaName in arguments.Metadata ) {
			headers[ "X-Amz-Meta-" & metaName ] = arguments.Metadata[ metaName ];
		}
		return apiCall( requestSettings, "putObject", "PUT", "/" & arguments.ObjectKey, {}, headers, content, arguments.timeout );
	}

	/**
	 * Copies an object (the metadata of the source is kept)
	 */
	public any function copyObject(
		required string SourceBucket,
		required string SourceObjectKey,
		required string DestinationBucket,
		required string DestinationObjectKey,
		string Acl = "",
		string ContentDisposition = "",
		string ContentType = "",
		string StorageClass = "",
		string WebsiteRedirectLocation = "",
		string VersionId = ""
	) {
		arguments.Bucket = arguments.DestinationBucket;
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var src = splitBucket( arguments.SourceBucket );
		var srcKey = len( src.prefix ) ? src.prefix & "/" & arguments.SourceObjectKey : arguments.SourceObjectKey;
		var headers = {};
		headers[ "X-Amz-Copy-Source" ] = encodeUrl( "/" & src.bucket & "/" & srcKey, false );
		if ( len( arguments.VersionId ) ) headers[ "X-Amz-Copy-Source" ] &= "?versionId=" & arguments.VersionId;
		for ( var name in [ "ContentDisposition", "ContentType" ] ) {
			if ( len( arguments[ name ] ) ) headers[ parseKey( name ) ] = arguments[ name ];
		}
		for ( var amzName in [ "Acl", "StorageClass", "WebsiteRedirectLocation" ] ) {
			if ( len( arguments[ amzName ] ) ) headers[ "X-Amz-" & parseKey( amzName ) ] = arguments[ amzName ];
		}
		var apiResponse = apiCall( requestSettings, "copyObject", "PUT", "/" & arguments.DestinationObjectKey, {}, headers );
		if ( isXML( apiResponse.rawData ) ) apiResponse[ "data" ] = parseXmlDocument( apiResponse.rawData );
		return apiResponse;
	}

	/**
	 * Deletes an object (or one version of it), returns 204
	 */
	public any function deleteObject( required string Bucket, required string ObjectKey, string VersionId = "" ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var queryParams = {};
		if ( len( arguments.VersionId ) ) queryParams[ "versionId" ] = arguments.VersionId;
		return apiCall( requestSettings, "deleteObject", "DELETE", "/" & arguments.ObjectKey, queryParams );
	}

	/**
	 * Deletes up to 1000 objects with one request
	 * @ObjectKeys array of keys or structs with ObjectKey and VersionId
	 * @Quiet only return errors
	 */
	public any function deleteMultipleObjects( required string Bucket, required array ObjectKeys, boolean Quiet = false ) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var xmlBody = '<?xml version="1.0" encoding="UTF-8"?>#chr( 10 )#<Delete>';
		xmlBody &= "<Quiet>" & ( arguments.Quiet ? "true" : "false" ) & "</Quiet>";
		for ( var item in arguments.ObjectKeys ) {
			var objectKey = "";
			var versionId = "";
			if ( isStruct( item ) ) {
				objectKey = item.ObjectKey ?: "";
				versionId = item.VersionId ?: "";
			}
			else if ( isSimpleValue( item ) ) {
				objectKey = item;
			}
			if ( len( objectKey ) ) {
				xmlBody &= "<Object><Key>#xmlEncode( prefixed( requestSettings, objectKey ) )#</Key>";
				if ( len( versionId ) ) xmlBody &= "<VersionId>#xmlEncode( versionId )#</VersionId>";
				xmlBody &= "</Object>";
			}
		}
		xmlBody &= "</Delete>";
		var headers = { "Content-MD5": md5Base64( charsetDecode( xmlBody, "utf-8" ) ) };
		var apiResponse = apiCall( requestSettings, "deleteMultipleObjects", "POST", "/", { "delete": "" }, headers, xmlBody );
		if ( isXML( apiResponse.rawData ) ) apiResponse[ "data" ] = parseXmlDocument( apiResponse.rawData );
		return apiResponse;
	}

	/**
	 * Form fields for a browser based upload with POST, an array of structs with name and value
	 * @ObjectKey the key, or a struct { name: "key", value, startsWith }
	 * @FormFields additional form fields (structs with name and value, or startsWith), added to the policy
	 * @MaxSize maximum size in bytes, 0 = no limit
	 * @Expires validity of the policy in seconds
	 */
	public array function getFormPostParams(
		required string Bucket,
		required any ObjectKey,
		array FormFields = [],
		numeric MaxSize = 0,
		numeric Expires = 300
	) {
		var requestSettings = resolveRequestSettings( argumentCollection = arguments );
		var cred = len( variables.presignCredentials.awsKey ?: "" ) ? variables.presignCredentials : requestSettings.awsCredentials;
		cred = S3FacadeCall( "credentials", cred.isEmpty() ? variables.credentials : cred );
		var requestTime = now();
		var isoTime = iso8601( requestTime );
		var postParams = [];

		var expiration = iso8601Full( dateAdd( "s", arguments.Expires, requestTime ) );
		var conditions = [ { "name": "bucket", "value": requestSettings.bucket } ];
		var keyField = isSimpleValue( arguments.ObjectKey ) ? { "name": "key", "value": arguments.ObjectKey } : duplicate( arguments.ObjectKey );
		if ( keyField.keyExists( "value" ) ) keyField.value = prefixed( requestSettings, keyField.value );
		if ( keyField.keyExists( "startsWith" ) ) keyField.startsWith = prefixed( requestSettings, keyField.startsWith );
		conditions.append( keyField );
		postParams.append( keyField );
		conditions.append( arguments.FormFields, true );
		if ( arguments.MaxSize > 0 ) conditions.append( [ "content-length-range", 0, arguments.MaxSize ] );

		var authParams = [
			{ "name": "X-Amz-Algorithm", "value": "AWS4-HMAC-SHA256" },
			{ "name": "X-Amz-Credential", "value": cred.awsKey & "/" & left( isoTime, 8 ) & "/" & requestSettings.region & "/s3/aws4_request" },
			{ "name": "X-Amz-Date", "value": isoTime }
		];
		if ( len( cred.token ) ) authParams.append( { "name": "X-Amz-Security-Token", "value": cred.token } );
		conditions.append( authParams, true );
		postParams.append( authParams, true );

		var policyConditions = [];
		for ( var item in conditions ) {
			if ( isArray( item ) ) policyConditions.append( item );
			else if ( item.keyExists( "startsWith" ) ) policyConditions.append( [ [ "starts-with", "$" & item.name, item.startsWith ] ], true );
			else policyConditions.append( { "#item.name#": item.value } );
		}
		var policyString = reReplace( serializeJSON( { "expiration": expiration, "conditions": policyConditions } ), "[\r\n]+", "", "all" );
		var base64Policy = binaryEncode( charsetDecode( policyString, "utf-8" ), "base64" );
		postParams.append( { "name": "Policy", "value": base64Policy } );
		postParams.append( {
			"name": "X-Amz-Signature",
			"value": S3FacadeCall( "sign", { awsSecretKey: cred.awsSecretKey, dateShort: left( isoTime, 8 ), region: requestSettings.region, service: "s3", stringToSign: base64Policy } )
		} );
		return postParams;
	}

	// ---------------------------------------------------------------------------------------------------- private

	private struct function resolveRequestSettings( struct awsCredentials = {}, string region = variables.defaultRegion, string bucket = "" ) {
		var settings = {
			awsCredentials: arguments.awsCredentials.isEmpty() ? {} : normalizeCredentials( arguments.awsCredentials ),
			region: len( arguments.region ) ? arguments.region : variables.defaultRegion,
			bucket: "",
			prefix: ""
		};
		if ( len( arguments.bucket ) ) {
			var b = splitBucket( arguments.bucket );
			settings.bucket = b.bucket;
			settings.prefix = b.prefix;
		}
		return settings;
	}

	private struct function normalizeCredentials( required struct cred ) {
		return {
			awsKey: trim( cred.awsKey ?: ( cred.accessKey ?: ( cred.accessKeyId ?: "" ) ) ),
			awsSecretKey: trim( cred.awsSecretKey ?: ( cred.secretKey ?: ( cred.secretAccessKey ?: "" ) ) ),
			token: trim( cred.token ?: ( cred.sessionToken ?: "" ) )
		};
	}

	/** "my-bucket/reports/2026" -> { bucket: "my-bucket", prefix: "reports/2026" } */
	private struct function splitBucket( required string bucket ) {
		var b = reReplace( trim( arguments.bucket ), "^/+|/+$", "", "all" );
		var index = find( "/", b );
		if ( !index ) return { bucket: b, prefix: "" };
		return { bucket: left( b, index - 1 ), prefix: reReplace( mid( b, index + 1, len( b ) ), "^/+|/+$", "", "all" ) };
	}

	private string function prefixed( required struct requestSettings, required string key ) {
		if ( !len( requestSettings.prefix ) ) return arguments.key;
		return requestSettings.prefix & "/" & reReplace( arguments.key, "^/+", "" );
	}

	private boolean function virtualHostStyle( required struct requestSettings ) {
		return len( requestSettings.bucket ) && !find( ".", requestSettings.bucket ) && !len( variables.host );
	}

	private string function getHost( required struct requestSettings ) {
		var h = len( variables.host ) ? variables.host : ( requestSettings.region == "us-east-1" ? "s3.amazonaws.com" : "s3." & requestSettings.region & ".amazonaws.com" );
		if ( virtualHostStyle( requestSettings ) ) h = requestSettings.bucket & "." & h;
		return h;
	}

	private string function getPath( required struct requestSettings, required string path ) {
		var p = arguments.path;
		if ( len( requestSettings.prefix ) && p != "/" ) p = "/" & prefixed( requestSettings, p );
		if ( len( requestSettings.bucket ) && !virtualHostStyle( requestSettings ) ) p = "/" & requestSettings.bucket & ( p == "/" ? "" : p );
		return p;
	}

	private struct function callCredentials( required struct requestSettings ) {
		var cred = requestSettings.awsCredentials.isEmpty() ? variables.credentials : requestSettings.awsCredentials;
		return { awsKey: cred.awsKey, awsSecretKey: cred.awsSecretKey, token: cred.token };
	}

	private string function presign(
		required struct requestSettings,
		required string method,
		required string path,
		struct queryParams = {},
		numeric expires = 300
	) {
		var cred = len( variables.presignCredentials.awsKey ?: "" ) ? variables.presignCredentials : callCredentials( requestSettings );
		var args = {
			method: uCase( arguments.method ),
			ssl: variables.useSSL,
			host: getHost( requestSettings ),
			path: getPath( requestSettings, arguments.path ),
			query: arguments.queryParams,
			region: requestSettings.region,
			expires: arguments.expires
		};
		structAppend( args, cred );
		return S3FacadeCall( "presign", args );
	}

	private any function apiCall(
		required struct requestSettings,
		required string operation,
		string httpMethod = "GET",
		string path = "/",
		struct queryParams = {},
		struct headers = {},
		any payload = "",
		numeric timeout = 0,
		string charset = ""
	) {
		var host = getHost( requestSettings );
		var body = "";
		if ( !isSimpleValue( arguments.payload ) || len( arguments.payload ) ) body = toBytes( arguments.payload, "utf-8" );
		var args = {
			method: arguments.httpMethod,
			ssl: variables.useSSL,
			host: host,
			path: getPath( requestSettings, arguments.path ),
			query: arguments.queryParams,
			headers: arguments.headers,
			body: body,
			region: requestSettings.region,
			timeout: arguments.timeout * 1000
		};
		structAppend( args, callCredentials( requestSettings ) );
		var objectName = arguments.path == "/" ? "" : prefixed( requestSettings, mid( arguments.path, 2, len( arguments.path ) ) );

		var requestStart = getTickCount();
		var apiResponse = {};
		try {
			var raw = S3FacadeCall( "request", args );
		}
		catch ( any e ) {
			apiResponse[ "responseTime" ] = getTickCount() - requestStart;
			apiResponse[ "responseHeaders" ] = {};
			apiResponse[ "statusCode" ] = "500";
			apiResponse[ "rawData" ] = "";
			apiResponse[ "host" ] = host;
			apiResponse[ "error" ] = { "Code": "", "Message": e.message };
			apiResponse[ "data" ] = { "Code": "" };
			notifyError( arguments.operation, 500, "", e.message, requestSettings.bucket, objectName, e );
			return apiResponse;
		}
		apiResponse[ "responseTime" ] = getTickCount() - requestStart;
		apiResponse[ "responseHeaders" ] = raw.headers;
		apiResponse[ "statusCode" ] = toString( raw.statusCode );
		apiResponse[ "rawData" ] = decodeBody( raw.body, raw.headers, arguments.charset );
		apiResponse[ "host" ] = host;

		if ( raw.statusCode >= 300 ) {
			var err = {};
			if ( isSimpleValue( apiResponse.rawData ) && isXML( apiResponse.rawData ) ) {
				try {
					err = parseXmlDocument( apiResponse.rawData );
				}
				catch ( any ignore ) {
					err = {};
				}
				if ( !isStruct( err ) ) err = {};
			}
			if ( !len( err.Code ?: "" ) ) err[ "Code" ] = codeFromStatus( raw.statusCode, len( objectName ) > 0 );
			if ( !len( err.Message ?: "" ) ) err[ "Message" ] = len( raw.statusText ) ? raw.statusText : "HTTP status " & raw.statusCode;
			apiResponse[ "error" ] = err;
			apiResponse[ "data" ] = { "Code": err.Code };
			notifyError( arguments.operation, raw.statusCode, err.Code, err.Message, requestSettings.bucket, objectName );
		}
		return apiResponse;
	}

	private string function codeFromStatus( required numeric statusCode, required boolean hasObject ) {
		switch ( arguments.statusCode ) {
			case 404:
				return arguments.hasObject ? "NotFound" : "NoSuchBucket";
			case 403:
				return "AccessDenied";
			case 301:
				return "PermanentRedirect";
			case 307:
				return "TemporaryRedirect";
			case 400:
				return "BadRequest";
			case 304:
				return "NotModified";
			case 409:
				return "Conflict";
			case 412:
				return "PreconditionFailed";
		}
		return "";
	}

	private void function notifyError(
		required string operation,
		required numeric statusCode,
		required string errorCode,
		required string message,
		string bucketName = "",
		string objectName = "",
		any exception
	) {
		if ( isNull( variables.errorListener ) || arguments.statusCode == 404 ) return;
		var info = {
			operation: arguments.operation,
			statusCode: arguments.statusCode,
			errorCode: arguments.errorCode,
			message: arguments.message,
			bucketName: arguments.bucketName,
			objectName: arguments.objectName
		};
		if ( !isNull( arguments.exception ) ) info.exception = arguments.exception;
		try {
			var listener = variables.errorListener;
			if ( isCustomFunction( listener ) || isClosure( listener ) ) listener( info );
			else if ( isObject( listener ) ) listener.onS3Error( info );
		}
		catch ( any e ) {
			writeLog( type = "error", log = "application", text = "S3Client: the errorListener failed: " & e.message );
		}
	}

	private any function decodeBody( required binary body, required struct headers, string charset = "" ) {
		if ( !len( arguments.body ) ) return "";
		var contentType = "";
		for ( var name in arguments.headers ) {
			if ( name == "content-type" ) contentType = arguments.headers[ name ];
		}
		if ( len( arguments.charset ) ) return toString( arguments.body, arguments.charset );
		if ( !reFindNoCase( "^\s*(text/|message/|application/([a-z0-9.+-]*\+)?(xml|json|javascript|x-javascript|ecmascript|x-www-form-urlencoded)\b|application/x-amz-json)", contentType ) ) {
			return arguments.body;
		}
		var cs = reMatchNoCase( "charset\s*=\s*[""']?[^""';\s]+", contentType );
		var enc = arrayLen( cs ) ? reReplace( listRest( cs[ 1 ], "=" ), "[""'\s]", "", "all" ) : "utf-8";
		try {
			return toString( arguments.body, enc );
		}
		catch ( any e ) {
			return toString( arguments.body, "utf-8" );
		}
	}

	private binary function toBytes( required any content, string charset = "utf-8" ) {
		if ( isBinary( arguments.content ) ) return arguments.content;
		if ( isXML( arguments.content ) && !isSimpleValue( arguments.content ) ) return charsetDecode( toString( arguments.content ), "utf-8" );
		return charsetDecode( toString( arguments.content ), arguments.charset );
	}

	private string function md5Base64( required binary content ) {
		return binaryEncode( binaryDecode( hash( arguments.content, "MD5" ), "hex" ), "base64" );
	}

	private string function getPartsPayload( required array Parts ) {
		var ret = '<?xml version="1.0" encoding="UTF-8"?>';
		ret &= '<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">';
		for ( var part in arguments.Parts ) {
			ret &= "<Part><ETag>#xmlEncode( part.ETag )#</ETag><PartNumber>#part.PartNumber#</PartNumber></Part>";
		}
		ret &= "</CompleteMultipartUpload>";
		return ret;
	}

	// helpers from aws-cfml com/utils.cfc

	private any function parseXmlDocument( required string xmlDocument ) {
		return parseXmlNode( xmlParse( arguments.xmlDocument ).xmlRoot );
	}

	private any function parseXmlElement( required string xmlDocument, required string elementName ) {
		var result = [];
		var elementNodes = xmlSearch( xmlParse( arguments.xmlDocument ), "//*[ local-name() = '#arguments.elementName#' ]" );
		for ( var thisNode in elementNodes ) {
			result.append( parseXmlNode( thisNode ) );
		}
		return result.len() ? ( result.len() > 1 ? result : result[ 1 ] ) : "";
	}

	private any function parseXmlNode( required xml xmlNode ) {
		var result = {};
		for ( var attr in structKeyArray( arguments.xmlNode.xmlAttributes ) ) {
			result[ attr ] = arguments.xmlNode.xmlAttributes[ attr ];
		}
		for ( var thisChild in arguments.xmlNode.xmlChildren ) {
			var xmlText = thisChild.xmlText.trim();
			var thisValue = ( len( xmlText ) || !thisChild.xmlChildren.len() ) ? xmlText : parseXmlNode( thisChild );
			if ( !result.keyExists( thisChild.XmlName ) ) {
				result[ thisChild.XmlName ] = thisValue;
			}
			else {
				if ( !isArray( result[ thisChild.XmlName ] ) ) result[ thisChild.XmlName ] = [ result[ thisChild.XmlName ] ];
				result[ thisChild.XmlName ].append( thisValue );
			}
		}
		var resultKeys = result.keyArray();
		if ( resultKeys.len() == 1 && isArray( result[ resultKeys[ 1 ] ] ) ) return result[ resultKeys[ 1 ] ];
		return result;
	}

	private string function parseKey( required string paramKey ) {
		var key = [];
		for ( var character in arguments.paramKey.listToArray( "" ) ) {
			if ( arrayLen( key ) && asc( character ) != asc( lCase( character ) ) ) key.append( "-" );
			key.append( lCase( character ) );
		}
		return key.toList( "" );
	}

	/** RFC 3986 encoding like aws-cfml (unreserved characters stay, everything else is percent encoded as UTF-8) */
	private string function encodeUrl( required string str, boolean encodeSlash = true ) {
		var hex = uCase( binaryEncode( charsetDecode( arguments.str, "utf-8" ), "hex" ) );
		var result = [];
		for ( var i = 1; i < len( hex ); i += 2 ) {
			var pair = mid( hex, i, 2 );
			var b = inputBaseN( pair, 16 );
			if ( ( b >= 65 && b <= 90 ) || ( b >= 97 && b <= 122 ) || ( b >= 48 && b <= 57 ) || b == 45 || b == 46 || b == 95 || b == 126 || ( b == 47 && !arguments.encodeSlash ) ) {
				result.append( chr( b ) );
			}
			else {
				result.append( "%" & pair );
			}
		}
		return arrayToList( result, "" );
	}

	/** XML escaping without the ESAPI extension */
	private string function xmlEncode( required string str ) {
		return replaceList( arguments.str, "&,<,>,"",'", "&amp;,&lt;,&gt;,&quot;,&apos;" );
	}

	private string function iso8601( date dateToFormat = now() ) {
		return dateTimeFormat( arguments.dateToFormat, "yyyymmdd", "UTC" ) & "T" & dateTimeFormat( arguments.dateToFormat, "HHnnss", "UTC" ) & "Z";
	}

	private string function iso8601Full( date dateToFormat = now() ) {
		return dateTimeFormat( arguments.dateToFormat, "yyyy-mm-dd", "UTC" ) & "T" & dateTimeFormat( arguments.dateToFormat, "HH:nn:ss", "UTC" ) & ".000Z";
	}

}
