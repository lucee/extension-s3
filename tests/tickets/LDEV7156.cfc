/**
 * LDEV-7156: s3Delete() needs no s3:ListBucket for a single object. With listFirst=false the exact key is
 * deleted with a single DeleteObject request, without listing the bucket first. (With the default
 * listFirst=true the same single request is sent when the listing is denied with a 403, that needs a
 * restricted user on a real S3 and can't be tested against the MinIO of the CI.)
 * https://luceeserver.atlassian.net/browse/LDEV-7156
 *
 * Runs against the S3 compatible server from the S3_CUSTOM_* environment variables (MinIO in the CI).
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {

		describe( title="LDEV-7156: s3Delete() listFirst", skip=!CustomS3::isSupported(), body=function() {

			beforeEach( function() {
				ctx = CustomS3::prepare( "7156" );
			});

			afterEach( function() {
				CustomS3::cleanup( ctx );
			});

			it( title="listFirst=false deletes the object and clears the cache", body=function() {
				var obj = CustomS3::key( ctx, "single.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello" );
				// the existence is cached, the delete has to clear the cache
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeTrue();

				s3Delete( bucketName=ctx.bucket, objectName=obj, listFirst=false );

				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();
			});

			it( title="listFirst=false deletes only the exact key", body=function() {
				var a = CustomS3::key( ctx, "dir/a.txt" );
				var b = CustomS3::key( ctx, "dir/b.txt" );
				var c = CustomS3::key( ctx, "dir/a.txt.bak" );
				s3Write( bucketName=ctx.bucket, objectName=a, value="a" );
				s3Write( bucketName=ctx.bucket, objectName=b, value="b" );
				s3Write( bucketName=ctx.bucket, objectName=c, value="c" );

				s3Delete( bucketName=ctx.bucket, objectName=a, listFirst=false );

				expect( s3Exists( bucketName=ctx.bucket, objectName=a ) ).toBeFalse();
				expect( s3Exists( bucketName=ctx.bucket, objectName=b ) ).toBeTrue();
				expect( s3Exists( bucketName=ctx.bucket, objectName=c ) ).toBeTrue();
			});

			it( title="listFirst=false does not delete the children of a folder, even with force=true", body=function() {
				var dir = CustomS3::key( ctx, "folder" );
				s3Write( bucketName=ctx.bucket, objectName=dir & "/child.txt", value="child" );

				// there is no object with the key of the folder, only children
				s3Delete( bucketName=ctx.bucket, objectName=dir, force=true, ignoreMissing=true, listFirst=false );

				expect( s3Exists( bucketName=ctx.bucket, objectName=dir & "/child.txt" ) ).toBeTrue();
			});

			it( title="listFirst=false and a missing object", body=function() {
				var obj = CustomS3::key( ctx, "missing.txt" );
				// ignoreMissing=true: not an error, like the DeleteObject operation of S3
				s3Delete( bucketName=ctx.bucket, objectName=obj, ignoreMissing=true, listFirst=false );
				// by default an error, as with the listing
				expect( function() {
					s3Delete( bucketName=ctx.bucket, objectName=obj, listFirst=false );
				}).toThrow( message="does not exist" );
			});

			it( title="listFirst=false, positional arguments", body=function() {
				var obj = CustomS3::key( ctx, "positional.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello" );

				s3Delete( ctx.bucket, obj, true, nullValue(), nullValue(), nullValue(), 10000, false, false, false );

				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();
			});

			it( title="listFirst=true (the default) still handles a directory", body=function() {
				var dir = CustomS3::key( ctx, "dirdefault" );
				s3Write( bucketName=ctx.bucket, objectName=dir & "/a.txt", value="a" );
				s3Write( bucketName=ctx.bucket, objectName=dir & "/b.txt", value="b" );

				expect( function() {
					s3Delete( bucketName=ctx.bucket, objectName=dir, force=false, listFirst=true );
				}).toThrow( message="not empty" );

				s3Delete( bucketName=ctx.bucket, objectName=dir, force=true, listFirst=true );

				expect( s3Exists( bucketName=ctx.bucket, objectName=dir & "/a.txt" ) ).toBeFalse();
				expect( s3Exists( bucketName=ctx.bucket, objectName=dir & "/b.txt" ) ).toBeFalse();
			});

			it( title="listFirst has no effect with an array of objects or a bucket", body=function() {
				var a = CustomS3::key( ctx, "arr-a.txt" );
				s3Write( bucketName=ctx.bucket, objectName=a, value="a" );
				var result = s3Delete( bucketName=ctx.bucket, objectName=[ a ], listFirst=false );
				expect( result.deleted ).toHaveLength( 1 );
				expect( s3Exists( bucketName=ctx.bucket, objectName=a ) ).toBeFalse();
			});

		});
	}

}
