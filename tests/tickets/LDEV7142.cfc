/**
 * LDEV-7142: s3GeneratePostPolicy() builds and signs (SigV4) a POST policy for browser form uploads.
 * https://luceeserver.atlassian.net/browse/LDEV-7142
 *
 * The first suites need no S3 server (application LDEV7142/Application.cfc, the "cfg" url variable selects the
 * configuration); the upload suite runs against the S3 compatible server from the S3_CUSTOM_* environment variables
 * (MinIO in the CI).
 */
import java.lang.System;

component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	variables.SECRET = "ldev7142/secret+key";
	variables.ACCESS = "AKIDLDEV7142";

	function run( testResults, testBox ) {

		describe( title="LDEV-7142: s3GeneratePostPolicy structure and signature (offline)", body=function() {

			it( title="returns url, fields in the order S3 needs and the expiration", body=function() {
				var res = call( {}, { bucket: "ldev7142", objectName: "uploads/a.png", conditions: {
					acl: "private", contentType: "image/png", contentLengthRange: [ 1, 1000 ], metadata: { Owner: "42" },
					storageClass: "STANDARD", successActionStatus: 201, successActionRedirect: "https://www.lucee.org/done"
				} } );
				expect( res.url ).toBe( "http://127.0.0.1:1/ldev7142/" );
				expect( res.fieldNames ).toBe( [ "key", "acl", "Content-Type", "x-amz-meta-owner", "x-amz-storage-class", "success_action_status",
					"success_action_redirect", "policy", "x-amz-algorithm", "x-amz-credential", "x-amz-date", "x-amz-signature" ] );
				var f = res.fields;
				expect( f.key ).toBe( "uploads/a.png" );
				expect( f.acl ).toBe( "private" );
				expect( f[ "Content-Type" ] ).toBe( "image/png" );
				expect( f[ "x-amz-meta-owner" ] ).toBe( "42" );
				expect( f[ "success_action_status" ] ).toBe( "201" );
				expect( f[ "x-amz-algorithm" ] ).toBe( "AWS4-HMAC-SHA256" );
				expect( f[ "x-amz-credential" ] ).toMatch( "^#ACCESS#/\d{8}/us-east-1/s3/aws4_request$" );
				expect( f ).notToHaveKey( "x-amz-security-token" );
				expect( serializeJSON( res ) ).notToInclude( SECRET );

				var p = decode( f.policy );
				expect( p.expiration ).toMatch( "^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$" );
				expect( serializeJSON( p.conditions ) ).toBe( serializeJSON( [
					{ "bucket": "ldev7142" }, { "key": "uploads/a.png" }, { "acl": "private" }, { "Content-Type": "image/png" },
					[ "content-length-range", 1, 1000 ], { "x-amz-meta-owner": "42" }, { "x-amz-storage-class": "STANDARD" },
					{ "success_action_status": "201" }, { "success_action_redirect": "https://www.lucee.org/done" },
					{ "x-amz-algorithm": "AWS4-HMAC-SHA256" }, { "x-amz-credential": f[ "x-amz-credential" ] }, { "x-amz-date": f[ "x-amz-date" ] }
				] ) );
				expect( f[ "x-amz-signature" ] ).toBe( signature( f ) );
			});

			it( title="keyPrefix: the key field is prefix${filename}, startsWith conditions return no field", body=function() {
				var res = call( {}, { bucket: "ldev7142", keyPrefix: "/user/42/", conditions: { contentType: { startsWith: "image/" }, metadata: { "x-amz-meta-tag": { startsWith: "" } } } } );
				expect( res.fields.key ).toBe( "user/42/${filename}" );
				expect( res.fields ).notToHaveKey( "Content-Type" );
				expect( res.fields ).notToHaveKey( "x-amz-meta-tag" );
				var c = decode( res.fields.policy ).conditions;
				expect( serializeJSON( c[ 2 ] ) ).toBe( serializeJSON( [ "starts-with", "$key", "user/42/" ] ) );
				expect( serializeJSON( c[ 3 ] ) ).toBe( serializeJSON( [ "starts-with", "$Content-Type", "image/" ] ) );
				expect( serializeJSON( c[ 4 ] ) ).toBe( serializeJSON( [ "starts-with", "$x-amz-meta-tag", "" ] ) );
				expect( res.fields[ "x-amz-signature" ] ).toBe( signature( res.fields ) );
			});

			it( title="keys and values that need JSON escaping round-trip", body=function() {
				var key = 'a "quoted" \ back' & chr( 9 ) & "tab/file.txt"; // ASCII only: the arguments travel through the url of an internal request
				var res = call( {}, { bucket: "ldev7142", objectName: key, conditions: { metadata: { note: 'say "hi"' } } } );
				var c = decode( res.fields.policy ).conditions;
				expect( c[ 2 ].key ).toBe( key );
				expect( c[ 3 ][ "x-amz-meta-note" ] ).toBe( 'say "hi"' );
				expect( res.fields.key ).toBe( key );
			});

			it( title="default expiration is one hour", body=function() {
				var res = call( {}, { bucket: "ldev7142", objectName: "a.txt" } );
				var exp = parseDateTime( res.expiration );
				var nowUtc = dateConvert( "local2Utc", now() );
				expect( dateDiff( "n", nowUtc, exp ) ).toBeBetween( 58, 60 );
			});

			it( title="AWS: virtual host URL, path style for a dot in the bucket and with pathStyleAccess, scope of the configured region", body=function() {
				var aws = { host: "", defaultLocation: "eu-west-1" };
				var res = call( aws, { bucket: "ldev7142", objectName: "a.txt" } );
				expect( res.url ).toBe( "https://ldev7142.s3.eu-west-1.amazonaws.com/" );
				expect( res.fields[ "x-amz-credential" ] ).toInclude( "/eu-west-1/s3/aws4_request" );
				expect( call( aws, { bucket: "ldev.7142", objectName: "a.txt" } ).url ).toBe( "https://s3.eu-west-1.amazonaws.com/ldev.7142/" );
				expect( call( { host: "", defaultLocation: "eu-west-1", pathStyleAccess: true }, { bucket: "ldev7142", objectName: "a.txt" } ).url )
					.toBe( "https://s3.eu-west-1.amazonaws.com/ldev7142/" );
			});

			it( title="the bucket prefix/suffix mapping is used for url and policy, the scope uses the region of the mapping", body=function() {
				var res = call( { host: "", defaultLocation: "eu-west-1", prefixes: { "eu-west-1": "ldev7142-euw1-" } },
					{ bucket: "data", objectName: "a.txt" } );
				expect( res.url ).toBe( "https://ldev7142-euw1-data.s3.eu-west-1.amazonaws.com/" );
				var c = decode( res.fields.policy ).conditions;
				expect( c[ 1 ].bucket ).toBe( "ldev7142-euw1-data" );
				expect( serializeJSON( res ) ).notToInclude( '"data"' );
				expect( res.fields[ "x-amz-credential" ] ).toInclude( "/eu-west-1/s3/aws4_request" );
			});

			it( title="session credentials add x-amz-security-token to the fields and the policy", skip=len( server.system.environment.AWS_ACCESS_KEY_ID ?: "" ) > 0, body=function() {
				System::setProperty( "aws.accessKeyId", "ASIALDEV7142" );
				System::setProperty( "aws.secretKey", SECRET );
				System::setProperty( "aws.sessionToken", "token/ldev7142==" );
				try {
					// a host of its own, so a client of the chain is created for this spec
					var res = call( { chain: true, host: "127.0.0.1:" & randRange( 2000, 60000 ) }, { bucket: "ldev7142", objectName: "a.txt" } );
				}
				finally {
					System::clearProperty( "aws.accessKeyId" );
					System::clearProperty( "aws.secretKey" );
					System::clearProperty( "aws.sessionToken" );
				}
				expect( res.fields[ "x-amz-security-token" ] ).toBe( "token/ldev7142==" );
				expect( res.fieldNames[ arrayLen( res.fieldNames ) ] ).toBe( "x-amz-security-token" );
				expect( res.fields[ "x-amz-credential" ] ).toMatch( "^ASIALDEV7142/" );
				var c = decode( res.fields.policy ).conditions;
				expect( c[ arrayLen( c ) ][ "x-amz-security-token" ] ).toBe( "token/ldev7142==" );
				expect( res.fields[ "x-amz-signature" ] ).toBe( signature( res.fields ) );
			});
		});

		describe( title="LDEV-7142: s3GeneratePostPolicy validation (offline)", body=function() {

			it( title="invalid arguments throw before any request", body=function() {
				var cases = [
					[ { bucket: "b" }, "objectName or keyPrefix" ],
					[ { bucket: "b", objectName: "a", keyPrefix: "p/" }, "can not be used together" ],
					[ { bucket: "b", objectName: "a/${filename}" }, "keyPrefix" ],
					[ { bucket: "b", objectName: "a", expireSeconds: -10 }, "must be in the future" ],
					[ { bucket: "b", objectName: "a", expireSeconds: 8 * 24 * 3600 }, "7 days" ],
					[ { bucket: "b", objectName: "a", conditions: { foo: 1 } }, "valid conditions are" ],
					[ { bucket: "b", objectName: "a", conditions: { contentLengthRange: [ 10, 1 ] } }, "min is bigger than max" ],
					[ { bucket: "b", objectName: "a", conditions: { contentLengthRange: [ -1, 1 ] } }, "0 or more" ],
					[ { bucket: "b", objectName: "a", conditions: { contentLengthRange: [ 1 ] } }, "2 numbers" ],
					[ { bucket: "b", objectName: "a", conditions: { contentLengthRange: [ "a", "b" ] } }, "2 numbers" ],
					[ { bucket: "b", objectName: "a", conditions: { successActionStatus: 302 } }, "200, 201, 204" ],
					[ { bucket: "b", objectName: "a", conditions: { successActionRedirect: "/relative" } }, "absolute" ],
					[ { bucket: "b", objectName: "a", conditions: { acl: [ { group: "all", permission: "read" } ] } }, "canned ACL" ],
					[ { bucket: "b", objectName: "a", conditions: { acl: "everyone" } }, "everyone" ],
					[ { bucket: "b", objectName: "a", conditions: { metadata: { "zürich": "x" } } }, "ASCII" ],
					[ { bucket: "b", objectName: "a", conditions: { contentType: { prefix: "image/" } } }, "startsWith" ]
				];
				for ( var c in cases ) {
					var data = call( {}, c[ 1 ], true );
					expect( data ).toHaveKey( "error", serializeJSON( c[ 1 ] ) );
					expect( data.error ).toInclude( c[ 2 ] );
					expect( data.error ).notToInclude( SECRET );
				}
			});
		});

		describe( title="LDEV-7142: browser form upload with the POST policy", skip=!CustomS3::isSupported(), body=function() {

			beforeEach( function() {
				ctx = CustomS3::prepare( "7142" );
			});

			afterEach( function() {
				CustomS3::cleanup( ctx );
			});

			it( title="an upload with all fields succeeds and stores content type and metadata", body=function() {
				var obj = CustomS3::key( ctx, "upload.txt" );
				var res = s3GeneratePostPolicy( bucketNameOrPath=ctx.bucket, objectName=obj, conditions={
					contentType: "text/x-ldev7142", metadata: { owner: "42" }, contentLengthRange: [ 1, 1000 ], acl: "private"
				} );
				var rsp = post( res, "hello" );
				expect( rsp.status_code ).toBe( 204, rsp.fileContent );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "hello" );
				var md = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj );
				expect( md.contentType ).toBe( "text/x-ldev7142" );
				expect( md.metadata.owner ).toBe( "42" );
			});

			it( title="keyPrefix and successActionStatus 201", body=function() {
				var prefix = CustomS3::key( ctx, "user/" );
				var res = s3GeneratePostPolicy( bucketNameOrPath=ctx.bucket, keyPrefix=prefix, conditions={ successActionStatus: 201 } );
				var rsp = post( res, "hello", {}, "photo.txt" );
				expect( rsp.status_code ).toBe( 201, rsp.fileContent );
				expect( s3Exists( bucketName=ctx.bucket, objectName=prefix & "photo.txt" ) ).toBeTrue();
			});

			it( title="violations are rejected", body=function() {
				var prefix = CustomS3::key( ctx, "user/" );
				var res = s3GeneratePostPolicy( bucketNameOrPath=ctx.bucket, keyPrefix=prefix, conditions={
					contentType: { startsWith: "text/" }, contentLengthRange: [ 3, 10 ], metadata: { owner: "42" }
				} );
				var ok = { "Content-Type": "text/plain" };
				// key outside the prefix
				expect( post( res, "hello", { "Content-Type": "text/plain", key: CustomS3::key( ctx, "other/x.txt" ) } ).status_code ).toBeGTE( 400 );
				// wrong content type
				expect( post( res, "hello", { "Content-Type": "image/png" } ).status_code ).toBeGTE( 400 );
				// too small and too large
				var small = post( res, "x", ok );
				expect( small.status_code ).toBeGTE( 400 );
				var large = post( res, repeatString( "x", 20 ), ok );
				expect( large.status_code ).toBeGTE( 400 );
				// changed field value
				expect( post( res, "hello", { "Content-Type": "text/plain", "x-amz-meta-owner": "43" } ).status_code ).toBeGTE( 400 );
				// nothing was stored
				expect( s3ListBucket( bucketName=ctx.bucket, prefix=CustomS3::key( ctx, "" ) ).recordCount ).toBe( 0 );
				// the valid request works
				expect( post( res, "hello", ok ).status_code ).toBe( 204 );
			});

			it( title="an expired policy is rejected", body=function() {
				var obj = CustomS3::key( ctx, "expired.txt" );
				var res = s3GeneratePostPolicy( bucketNameOrPath=ctx.bucket, objectName=obj, expireDate=dateAdd( "s", 2, now() ) );
				sleep( 3500 );
				expect( post( res, "hello" ).status_code ).toBeGTE( 400 );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();
			});
		});
	}

	/** a multipart/form-data POST like a browser form: the fields in order, file last */
	private struct function post( required struct policy, required string body, struct override = {}, string filename = "file.txt" ) {
		var dir = getTempDirectory() & "ldev7142-" & createUUID() & "/";
		directoryCreate( dir );
		var file = dir & arguments.filename;
		fileWrite( file, arguments.body );
		try {
			var fields = structCopy( arguments.policy.fields );
			for ( var k in arguments.override ) fields[ k ] = arguments.override[ k ];
			http method="POST" url=arguments.policy.url result="local.rsp" multipart=true timeout=30 {
				for ( var k in fields ) httpparam type="formfield" name=k value=fields[ k ] encoded=false;
				httpparam type="file" name="file" file=file;
			}
			return rsp;
		}
		finally {
			directoryDelete( dir, true );
		}
	}

	private any function call( required struct cfg, required struct args, boolean full = false ) {
		var res = internalRequest( template: baseURI() & "index.cfm",
			url: { cfg: serializeJSON( arguments.cfg ), args: serializeJSON( arguments.args ) } );
		expect( isJSON( res.filecontent ) ).toBe( true, "no JSON returned: " & res.filecontent );
		var data = deserializeJSON( res.filecontent );
		if ( arguments.full ) return data;
		if ( structKeyExists( data, "error" ) ) throw( message="s3GeneratePostPolicy failed: " & data.error );
		return data.value;
	}

	private string function baseURI() {
		// the CI maps the tests of the extension to /testAdditional, locally they can be mapped to /test
		var folder = "tickets/LDEV7142/";
		if ( directoryExists( expandPath( "/testAdditional/" & folder ) ) ) return "/testAdditional/" & folder;
		return "/test/" & folder;
	}

	private struct function decode( required string policy ) {
		return deserializeJSON( charsetEncode( binaryDecode( arguments.policy, "base64" ), "utf-8" ) );
	}

	/** the signature computed independently (AWS Signature Version 4 for a POST policy) */
	private string function signature( required struct fields ) {
		var scope = listToArray( arguments.fields[ "x-amz-credential" ], "/" );
		var kDate = CustomS3::hmacBinary( "AWS4" & SECRET, scope[ 2 ] );
		var kRegion = CustomS3::hmacBinary( kDate, scope[ 3 ] );
		var kService = CustomS3::hmacBinary( kRegion, "s3" );
		var kSigning = CustomS3::hmacBinary( kService, "aws4_request" );
		return lcase( binaryEncode( CustomS3::hmacBinary( kSigning, arguments.fields.policy ), "hex" ) );
	}
}
