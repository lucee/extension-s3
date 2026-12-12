/**
 * LDEV-7141: s3GeneratePresignedURL() signs request headers (headers, acl) into the URL, and all canned ACLs of S3
 * are accepted (aws-exec-read, bucket-owner-read, bucket-owner-full-control, log-delivery-write in addition).
 * https://luceeserver.atlassian.net/browse/LDEV-7141
 *
 * Runs against the S3 compatible server from the S3_CUSTOM_* environment variables (MinIO in the CI).
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {

		describe( title="LDEV-7141: presigned URLs with signed request headers", skip=!CustomS3::isSupported(), body=function() {

			beforeEach( function() {
				ctx = CustomS3::prepare( "7141" );
			});

			afterEach( function() {
				CustomS3::cleanup( ctx );
			});

			it( title="the headers are listed in X-Amz-SignedHeaders (lower case, with host)", body=function() {
				var signedUrl = presign( CustomS3::key( ctx, "a.txt" ), { "Content-Type": "text/plain", "X-Amz-Meta-Owner": "42", "x-amz-storage-class": "STANDARD" }, "private" );
				var signed = signedHeaders( signedUrl );
				for ( var h in [ "content-type", "host", "x-amz-acl", "x-amz-meta-owner", "x-amz-storage-class" ] ) {
					expect( listFind( signed, h, ";" ) ).toBeGT( 0, h & " not in " & signed );
				}
				// signed headers are not added as query parameters
				expect( signedUrl ).notToInclude( "x-amz-meta-owner=" );
				expect( signedUrl ).notToInclude( "x-amz-acl=" );
			});

			it( title="a PUT with the signed headers stores content type and metadata", body=function() {
				var obj = CustomS3::key( ctx, "signed.txt" );
				var headers = { "Content-Type": "text/x-ldev7141", "x-amz-meta-owner": "42" };
				var signedUrl = presign( obj, headers );
				var rsp = put( signedUrl, "hello", headers );
				expect( rsp.status_code ).toBe( 200, rsp.fileContent );

				var md = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj );
				expect( md.contentType ).toBe( "text/x-ldev7141" );
				expect( md.metadata.owner ).toBe( "42" );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "hello" );
			});

			it( title="a PUT with a changed or missing signed header is rejected", body=function() {
				var obj = CustomS3::key( ctx, "rejected.txt" );
				var signedUrl = presign( obj, { "x-amz-meta-owner": "42" } );
				// AWS answers 403 (SignatureDoesNotMatch), some servers 400 for a missing signed header
				for ( var h in [ { "x-amz-meta-owner": "43" }, {} ] ) {
					var status = put( signedUrl, "hello", h ).status_code;
					expect( status ).toBeGTE( 400, serializeJSON( h ) );
					expect( status ).toBeLT( 500, serializeJSON( h ) );
				}
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();
			});

			it( title="responseHeaders keep the legacy x-amz-meta- query parameters", body=function() {
				var signedUrl = S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=CustomS3::key( ctx, "legacy.txt" ), httpMethod="PUT",
					responseHeaders={ "foo": "bar" }, headers={ "x-amz-meta-real": "1" } );
				expect( signedUrl ).toMatch( "[?&]x-amz-meta-foo=bar" );
				expect( listFind( signedHeaders( signedUrl ), "x-amz-meta-real", ";" ) ).toBeGT( 0 );
			});

			it( title="type and a Content-Type header with the same value are fine, different values throw", body=function() {
				var obj = CustomS3::key( ctx, "type.txt" );
				var signedUrl = S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, httpMethod="PUT", type="text/plain", headers={ "content-type": "text/plain" } );
				expect( listFind( signedHeaders( signedUrl ), "content-type", ";" ) ).toBeGT( 0 );
				expectError( function() {
					S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, httpMethod="PUT", type="text/plain", headers={ "Content-Type": "text/html" } );
				}, "different values" );
				expectError( function() {
					S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, httpMethod="PUT", acl="private", headers={ "x-amz-acl": "public-read" } );
				}, "different values" );
			});

			it( title="reserved and unknown header names, control characters and grants throw", body=function() {
				var obj = CustomS3::key( ctx, "invalid.txt" );
				for ( var name in [ "Host", "Authorization", "x-amz-date", "x-amz-security-token", "X-Amz-Signature", "x-amz-content-sha256" ] ) {
					expectError( function() {
						presign( obj, { "#name#": "x" } );
					}, lcase( name ) );
				}
				expectError( function() {
					presign( obj, { "x-custom": "x" } );
				}, "x-custom" );
				expectError( function() {
					presign( obj, { "x-amz-meta-a": "x" & chr( 10 ) & "y" } );
				}, "control character" );
				expectError( function() {
					presign( obj, { "x-amz-meta-a": "Zürich" } );
				}, "ASCII" );
				expectError( function() {
					presign( obj, {}, [ { group: "all", permission: "read" } ] );
				}, "grants" );
				expectError( function() {
					presign( obj, {}, "everyone" );
				}, "bucket-owner-full-control" );
			});
		});

		describe( title="LDEV-7141: all canned ACLs", skip=!CustomS3::isSupported(), body=function() {

			beforeEach( function() {
				ctx = CustomS3::prepare( "7141a" );
			});

			afterEach( function() {
				CustomS3::cleanup( ctx );
			});

			it( title="the new canned ACLs (all spellings) are accepted as presign acl", body=function() {
				var obj = CustomS3::key( ctx, "acl.txt" );
				var values = {
					"aws-exec-read": "aws-exec-read", "bucket owner read": "bucket-owner-read", "BUCKET_OWNER_FULL_CONTROL": "bucket-owner-full-control",
					"logdeliverywrite": "log-delivery-write", "Public-Read": "public-read", "authenticated read": "authenticated-read"
				};
				for ( var v in values ) {
					var signedUrl = presign( obj, {}, v );
					expect( listFind( signedHeaders( signedUrl ), "x-amz-acl", ";" ) ).toBeGT( 0, v );
				}
			});

			it( title="s3Write accepts the new canned ACLs (the conversion does not fail)", body=function() {
				for ( var acl in [ "aws-exec-read", "bucket-owner-read", "bucket-owner-full-control", "log-delivery-write" ] ) {
					var obj = CustomS3::key( ctx, acl & ".txt" );
					try {
						s3Write( bucketName=ctx.bucket, objectName=obj, value="x", acl=acl );
					}
					catch ( any e ) {
						// the server may refuse an ACL, that is an error of the server, not of the conversion
						expect( e.message ).notToInclude( "valid access control list", acl & ": " & e.message );
					}
				}
			});

			it( title="an invalid ACL lists the valid values", body=function() {
				expectError( function() {
					s3Write( bucketName=ctx.bucket, objectName=CustomS3::key( ctx, "x.txt" ), value="x", acl="everyone" );
				}, "bucket-owner-full-control" );
			});
		});
	}

	private string function presign( required string obj, struct headers = {}, any acl = "" ) {
		// the arguments are passed by name (the required arguments of a function are checked at compile time, an
		// argumentCollection does not pass that check), an empty struct / string means not set
		return S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=arguments.obj, httpMethod="PUT",
			expire=dateAdd( "n", 10, now() ), headers=arguments.headers, acl=arguments.acl );
	}

	private string function signedHeaders( required string signedUrl ) {
		var m = reMatchNoCase( "[?&]X-Amz-SignedHeaders=([^&]+)", arguments.signedUrl );
		expect( arrayLen( m ) ).toBe( 1, arguments.signedUrl );
		return urlDecode( listLast( m[ 1 ], "=" ) );
	}

	private struct function put( required string signedUrl, required string body, required struct headers ) {
		http method="PUT" url=arguments.signedUrl result="local.rsp" timeout=30 {
			for ( var h in arguments.headers ) httpparam type="header" name=h value=arguments.headers[ h ];
			httpparam type="body" value=arguments.body;
		}
		return rsp;
	}

	private function expectError( required function fn, required string text ) {
		var msg = "";
		try {
			arguments.fn();
		}
		catch ( any e ) {
			msg = e.message;
		}
		expect( len( msg ) ).toBeGT( 0, "no exception, expected one with [#arguments.text#]" );
		expect( msg ).toInclude( arguments.text );
	}
}
