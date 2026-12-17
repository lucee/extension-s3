/**
 * LDEV-7166: S3 Express One Zone directory buckets (names ending in "--x-s3").
 * https://luceeserver.atlassian.net/browse/LDEV-7166
 *
 * Runs only when S3_DIRECTORY_BUCKET names a directory bucket and Amazon credentials are configured, because
 * directory buckets are only available in some regions and are billed differently. The ACL checks do not need a
 * directory bucket, they fail before any request.
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {
		describe( title="LDEV-7166: ACLs on directory buckets are rejected", body=function() {
			it( title="s3GetACL, s3SetACL and s3AddACL on a directory bucket throw a clear error", body=function() {
				for ( var fn in [ "get", "set", "add" ] ) {
					var msg = "";
					try {
						if ( fn == "get" ) s3GetACL( bucketName="ldev7166--eun1-az1--x-s3", objectName="a.txt", accessKeyId="x", secretAccessKey="y" );
						else if ( fn == "set" ) s3SetACL( bucketName="ldev7166--eun1-az1--x-s3", objectName="a.txt", acl="public-read", accessKeyId="x", secretAccessKey="y" );
						else s3AddACL( bucketName="ldev7166--eun1-az1--x-s3", objectName="a.txt", acl="public-read", accessKeyId="x", secretAccessKey="y" );
					}
					catch ( any e ) {
						msg = e.message;
					}
					expect( msg ).toInclude( "ACLs are not supported on the directory bucket" );
				}
			} );

			it( title="the acl argument of s3Write on a directory bucket throws a clear error", body=function() {
				var msg = "";
				try {
					s3Write( bucketName="ldev7166--eun1-az1--x-s3", objectName="a.txt", value="x", acl="public-read", accessKeyId="x", secretAccessKey="y" );
				}
				catch ( any e ) {
					msg = e.message;
				}
				expect( msg ).toInclude( "ACLs are not supported on the directory bucket" );
			} );
		} );

		describe( title="LDEV-7166: directory bucket", skip=!hasDirectoryBucket(), body=function() {
			it( title="write, read, list, exists, metadata and delete through functions and s3:// paths", body=function() {
				var bucket = directoryBucket();
				useAmazon();
				var obj = "ldev7166/" & lcase( left( createUUID(), 8 ) ) & ".txt";
				try {
					s3Write( bucketName=bucket, objectName=obj, value="directory bucket" );
					expect( s3Read( bucketName=bucket, objectName=obj ) ).toBe( "directory bucket" );
					expect( s3Exists( bucketName=bucket, objectName=obj ) ).toBeTrue();
					var md = s3GetMetaData( bucketNameOrPath=bucket, objectName=obj );
					expect( md.size ).toBe( 16 );
					var list = s3ListBucket( bucketName=bucket, prefix="ldev7166/" );
					expect( list.recordCount ).toBeGTE( 1 );

					var path = "s3:///" & bucket & "/" & obj & ".vfs";
					fileWrite( path, "vfs directory bucket" );
					expect( fileRead( path ) ).toBe( "vfs directory bucket" );
					expect( directoryList( "s3:///" & bucket & "/ldev7166/" ).len() ).toBeGTE( 2 );
					fileDelete( path );

					var purl = s3GeneratePresignedURL( bucketNameOrPath=bucket, objectName=obj, expireDate=dateAdd( "n", 5, now() ) );
					cfhttp( url=purl, method="GET", result="local.res", throwOnError=false );
					expect( val( res.status_code ) ).toBe( 200 );
					expect( toString( res.fileContent ) ).toBe( "directory bucket" );
				}
				finally {
					try { s3Delete( bucketName=bucket, objectName=obj ); } catch ( any e ) {}
					try { s3Delete( bucketName=bucket, objectName=obj & ".vfs" ); } catch ( any e ) {}
				}
				expect( s3Exists( bucketName=bucket, objectName=obj ) ).toBeFalse();
			} );
		} );
	}

	private string function directoryBucket() {
		return trim( server.system.environment.S3_DIRECTORY_BUCKET ?: "" );
	}

	private boolean function hasDirectoryBucket() {
		return len( directoryBucket() ) > 0 && !Util::isAWSNotSupported();
	}

	private void function useAmazon() {
		var cred = Util::getAWSCredentials();
		application action="update" s3={ accessKeyId: cred.ACCESS_KEY_ID, awsSecretKey: cred.SECRET_KEY };
	}
}
