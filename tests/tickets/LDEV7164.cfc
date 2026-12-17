/**
 * LDEV-7164: presigned PUT URLs created with s3GeneratePresignedURL(httpMethod="PUT").
 * https://luceeserver.atlassian.net/browse/LDEV-7164
 *
 * Runs against the S3 compatible server from the S3_CUSTOM_* environment variables (MinIO in the CI) and against
 * Amazon S3 when credentials are configured.
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {
		describe( title="LDEV-7164: presigned PUT (custom S3 server)", skip=!CustomS3::isSupported(), body=function() {
			specs( "custom" );
		} );
		describe( title="LDEV-7164: presigned PUT (Amazon)", skip=Util::isAWSNotSupported(), body=function() {
			specs( "aws" );
		} );
	}

	private struct function setup( required string kind ) {
		if ( arguments.kind == "custom" ) return CustomS3::prepare( "7164" );
		var cred = Util::getAWSCredentials();
		application action="update" s3={ accessKeyId: cred.ACCESS_KEY_ID, awsSecretKey: cred.SECRET_KEY };
		var bucket = Util::createBucketName( "7164" );
		s3CreateBucket( bucketName=bucket );
		return { bucket: bucket, prefix: "", created: true };
	}

	private void function teardown( required struct ctx ) {
		if ( structKeyExists( ctx, "cred" ) && structKeyExists( ctx.cred, "HOST" ) ) CustomS3::cleanup( ctx );
		else {
			try { s3DeleteBucket( bucketName=ctx.bucket, force=true ); } catch ( any e ) {}
		}
	}

	private numeric function httpPut( required string url, required string body, string contentType = "" ) {
		var ct = arguments.contentType;
		cfhttp( url=arguments.url, method="PUT", result="local.res", throwOnError=false ) {
			if ( len( ct ) ) cfhttpparam( type="header", name="Content-Type", value=ct );
			cfhttpparam( type="body", value=arguments.body );
		}
		return val( res.status_code );
	}

	private string function contentTypeOf( required struct ctx, required string obj ) {
		var md = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, acl=false );
		for ( var k in ( md.headers ?: {} ) ) if ( compareNoCase( k, "Content-Type" ) == 0 ) return md.headers[ k ];
		return "";
	}

	private void function specs( required string kind ) {
		var me = this;
		it( title="a PUT URL with type accepts the upload and stores the content type", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "put-" & createUUID() & ".png" );
				var purl = s3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, httpMethod="PUT", expireDate=dateAdd( "n", 15, now() ), type="image/png" );
				expect( me.httpPut( toString( purl ), "png data", "image/png" ) ).toBe( 200 );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "png data" );
				expect( me.contentTypeOf( ctx, obj ) ).toBe( "image/png" );
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="a PUT with another Content-Type is rejected when Content-Type is signed", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "wrongtype-" & createUUID() & ".png" );
				var purl = s3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, httpMethod="PUT", expireDate=dateAdd( "n", 15, now() ), type="image/png" );
				expect( me.httpPut( toString( purl ), "png data", "text/plain" ) ).toBeGTE( 400 );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="a PUT URL without type accepts any content type", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "notype-" & createUUID() & ".txt" );
				var purl = s3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, method="PUT", expire=dateAdd( "n", 15, now() ) );
				expect( me.httpPut( toString( purl ), "plain", "text/plain" ) ).toBe( 200 );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "plain" );
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="an expired PUT URL is rejected", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "expired-" & createUUID() & ".txt" );
				var purl = s3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, httpMethod="PUT", expireDate=dateAdd( "s", 2, now() ) );
				sleep( 4000 );
				expect( me.httpPut( toString( purl ), "late" ) ).toBeGTE( 400 );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="a part URL with uploadId and partNumber still works", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "part-" & createUUID() & ".bin" );
				var uploadId = s3CreateMultipartUpload( bucketName=ctx.bucket, objectName=obj );
				var purl = s3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, expireDate=dateAdd( "n", 15, now() ), uploadId=uploadId, partNumber=1 );
				cfhttp( url=purl, method="PUT", result="local.res", throwOnError=false ) {
					cfhttpparam( type="body", value="part one" );
				}
				expect( val( res.status_code ) ).toBe( 200 );
				var etag = "";
				for ( var k in res.responseheader ) if ( compareNoCase( k, "ETag" ) == 0 ) etag = res.responseheader[ k ];
				s3CompleteMultipartUpload( bucketName=ctx.bucket, objectName=obj, uploadId=uploadId, parts=[ { partNumber: 1, eTag: etag } ] );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "part one" );
			}
			finally { me.teardown( ctx ); }
		} );
	}
}
