/**
 * LDEV-7145: s3GetMetaData( acl=false ) reads the metadata with one HEAD request (no listing, no ACL lookup),
 * and the headers struct also contains the headers the AWS SDK parses into typed fields (x-amz-expiration, ...).
 * https://luceeserver.atlassian.net/browse/LDEV-7145
 *
 * Runs against the S3 compatible server from the S3_CUSTOM_* environment variables (MinIO in the CI).
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {

		describe( title="LDEV-7145: s3GetMetaData acl=false and complete headers", skip=!CustomS3::isSupported(), body=function() {

			beforeEach( function() {
				ctx = CustomS3::prepare( "7145" );
			});

			afterEach( function() {
				CustomS3::cleanup( ctx );
			});

			it( title="acl=false returns the object keys without acl, owner and region", body=function() {
				var obj = CustomS3::key( ctx, "lean.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello", mimeType="text/plain" );
				s3SetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, metadata={ "user-id": "42", "size": "huge" } );

				var md = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, acl=false );

				expect( md.bucketName ).toBe( ctx.bucket );
				expect( md.objectName ).toBe( obj );
				expect( md.size ).toBe( 5 );
				expect( md.exists ).toBeTrue();
				expect( md.file ).toBeTrue();
				expect( md.directory ).toBeFalse();
				expect( md.bucket ).toBeFalse();
				expect( isDate( md.lastModified ) ).toBeTrue();
				expect( md ).toHaveKey( "eTag" );
				expect( md.contentType ).toInclude( "text/plain" );
				expect( md.metadata[ "user-id" ] ).toBe( "42" );
				expect( md.headers[ "x-amz-meta-user-id" ] ).toBe( "42" );
				expect( md.headers ).toHaveKey( "Content-Type" );
				for ( var k in [ "acl", "owner", "ownerName", "ownerId", "ownerNd", "region" ] ) {
					expect( md ).notToHaveKey( k );
				}
			});

			it( title="acl=false and acl=true return the same values for the shared keys", body=function() {
				var obj = CustomS3::key( ctx, "same.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello world", mimeType="text/plain" );

				var full = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj );
				var lean = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, acl=false );

				expect( full ).toHaveKey( "acl" );
				for ( var k in [ "bucketName", "objectName", "size", "eTag", "contentType", "contentLength", "exists", "file", "directory", "bucket" ] ) {
					expect( lean[ k ] ).toBe( full[ k ], k );
				}
				expect( listSort( structKeyList( lean.headers ), "textnocase" ) ).toBe( listSort( structKeyList( full.headers ), "textnocase" ) );
			});

			it( title="acl=true (default) still returns acl and the other keys", body=function() {
				var obj = CustomS3::key( ctx, "full.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello" );
				var md = s3GetMetaData( ctx.bucket, obj );
				expect( md ).toHaveKey( "acl" );
				expect( md ).toHaveKey( "size" );
				expect( md ).toHaveKey( "headers" );
				expect( md ).toHaveKey( "metadata" );
			});

			it( title="acl=false works with the path syntax", body=function() {
				var obj = CustomS3::key( ctx, "path.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello" );
				var md = s3GetMetaData( path="s3:///" & ctx.bucket & "/" & obj, acl=false );
				expect( md.size ).toBe( 5 );
				expect( md ).notToHaveKey( "acl" );
			});

			it( title="acl=false on a missing object throws with errorCode", body=function() {
				var obj = CustomS3::key( ctx, "missing.txt" );
				var err = "";
				try {
					s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, acl=false );
				}
				catch ( any e ) {
					err = e;
				}
				expect( isSimpleValue( err ) ).toBeFalse( "no exception thrown" );
				expect( listFindNoCase( "NotFound,NoSuchKey", err.errorCode ) ).toBeGT( 0, err.errorCode );
			});

			it( title="x-amz-expiration is in headers when a lifecycle rule matches", body=function() {
				var rule = "ldev7145-rule";
				var body = '<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><ID>#rule#</ID><Filter><Prefix></Prefix></Filter><Status>Enabled</Status><Expiration><Days>3</Days></Expiration></Rule></LifecycleConfiguration>';
				// PutBucketLifecycleConfiguration requires Content-MD5
				var md5 = binaryEncode( binaryDecode( hash( body, "MD5", "utf-8" ), "hex" ), "base64" );
				var rsp = CustomS3::signedRequest( ctx, "PUT", "/" & ctx.bucket, "lifecycle=", body, { "Content-MD5": md5 } );
				if ( !ctx.created || left( rsp.status_code, 1 ) != 2 ) {
					// a shared bucket (S3_CUSTOM_BUCKET) must not get a lifecycle rule, and not every server supports it
					systemOutput( "LDEV-7145: lifecycle not set (status #rsp.status_code#), expiration spec skipped", true );
					return;
				}
				var obj = CustomS3::key( ctx, "expire.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello" );

				for ( var acl in [ true, false ] ) {
					var md = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, acl=acl );
					if ( !structKeyExists( md, "expirationTime" ) ) {
						systemOutput( "LDEV-7145: the server sent no x-amz-expiration, expiration spec skipped", true );
						return;
					}
					expect( isDate( md.expirationTime ) ).toBeTrue();
					expect( md.expirationTimeRuleId ).toBe( rule );
					expect( md.headers[ "x-amz-expiration" ] ).toMatch( '^expiry-date="[A-Z][a-z]{2}, \d{2} [A-Z][a-z]{2} \d{4} \d{2}:\d{2}:\d{2} GMT", rule-id="#rule#"$' );
				}
			});
		});
	}
}
