/**
 * LDEV-7156: s3Delete() falls back to a single DeleteObject for the exact key when listing the bucket
 * is denied (403, no s3:ListBucket). That fallback needs a restricted user on a real S3 and can't be
 * tested against the MinIO of the CI, so this only checks that a normal delete still works.
 * https://luceeserver.atlassian.net/browse/LDEV-7156
 *
 * Runs against the S3 compatible server from the S3_CUSTOM_* environment variables (MinIO in the CI).
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {

		describe( title="LDEV-7156: s3Delete() of a single object", skip=!CustomS3::isSupported(), body=function() {

			beforeEach( function() {
				ctx = CustomS3::prepare( "7156" );
			});

			afterEach( function() {
				CustomS3::cleanup( ctx );
			});

			it( title="deletes the object and clears the cache", body=function() {
				var obj = CustomS3::key( ctx, "single.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello" );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeTrue();

				s3Delete( bucketName=ctx.bucket, objectName=obj );

				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();
			});

			it( title="deletes a directory with force=true, also an object that starts with the same name", body=function() {
				var dir = CustomS3::key( ctx, "dir" );
				s3Write( bucketName=ctx.bucket, objectName=dir & "/a.txt", value="a" );
				s3Write( bucketName=ctx.bucket, objectName=dir & "/b.txt", value="b" );
				var sibling = CustomS3::key( ctx, "dir.txt" );
				s3Write( bucketName=ctx.bucket, objectName=sibling, value="sibling" );

				s3Delete( bucketName=ctx.bucket, objectName=dir, force=true );

				expect( s3Exists( bucketName=ctx.bucket, objectName=dir & "/a.txt" ) ).toBeFalse();
				expect( s3Exists( bucketName=ctx.bucket, objectName=dir & "/b.txt" ) ).toBeFalse();
				expect( s3Exists( bucketName=ctx.bucket, objectName=sibling ) ).toBeTrue();
			});

		});
	}

}
