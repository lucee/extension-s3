/**
 * LDEV-7148: deleting a "directory" with more than 1000 objects sends the keys in batches of at most
 * 1000 per DeleteObjects request (the limit of the operation), so the delete no longer fails.
 * https://luceeserver.atlassian.net/browse/LDEV-7148
 *
 * Runs against the S3 compatible server from the S3_CUSTOM_* environment variables (MinIO in the CI).
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {

		describe( title="LDEV-7148: delete a directory with more than 1000 objects", skip=!CustomS3::isSupported(), body=function() {

			beforeEach( function() {
				ctx = CustomS3::prepare( "7148" );
			});

			afterEach( function() {
				CustomS3::cleanup( ctx );
			});

			it( title="s3Delete( force=true ) deletes a directory with 1001 objects", body=function() {
				var dir = CustomS3::key( ctx, "dir1001" );
				var keys = createObjects( ctx, dir, 1001 );
				var keep = CustomS3::key( ctx, "keep.txt" );
				s3Write( bucketName=ctx.bucket, objectName=keep, value="keep me" );
				// the existence is cached, the delete has to clear the cache
				expect( s3Exists( bucketName=ctx.bucket, objectName=keys[ 1 ] ) ).toBeTrue();
				expect( s3Exists( bucketName=ctx.bucket, objectName=keys[ 1001 ] ) ).toBeTrue();

				s3Delete( bucketName=ctx.bucket, objectName=dir, force=true );

				expectDeleted( ctx, dir, keys );
				expect( s3Exists( bucketName=ctx.bucket, objectName=keep ) ).toBeTrue();
			});

			it( title="directoryDelete( recursive=true ) deletes a directory with 2001 objects (3 batches)", body=function() {
				var dir = CustomS3::key( ctx, "dir2001" );
				var keys = createObjects( ctx, dir, 2001 );
				expect( s3Exists( bucketName=ctx.bucket, objectName=keys[ 2001 ] ) ).toBeTrue();

				directoryDelete( "s3:///" & ctx.bucket & "/" & dir, true );

				expectDeleted( ctx, dir, keys );
			});

			it( title="without force a directory that is not empty is still not deleted", body=function() {
				var dir = CustomS3::key( ctx, "notempty" );
				var keys = createObjects( ctx, dir, 3 );

				expect( function() {
					s3Delete( bucketName=ctx.bucket, objectName=dir, force=false );
				}).toThrow();

				for ( var k in keys ) expect( s3Exists( bucketName=ctx.bucket, objectName=k ) ).toBeTrue( k );
			});

			it( title="a missing directory with ignoreMissing=true is not an error", body=function() {
				s3Delete( bucketName=ctx.bucket, objectName=CustomS3::key( ctx, "missing-dir" ), force=true, ignoreMissing=true );
			});
		});
	}

	private array function createObjects( required struct ctx, required string dir, required numeric count ) {
		var keys = [];
		for ( var i = 1; i <= arguments.count; i++ ) {
			arrayAppend( keys, arguments.dir & "/file-" & numberFormat( i, "0000" ) & ".txt" );
		}
		var bucket = arguments.ctx.bucket;
		// the bodies are tiny, the writes run in parallel to keep the spec short
		arrayEach( keys, function( k ) {
			s3Write( bucketName=bucket, objectName=k, value="x" );
		}, true, 20 );
		return keys;
	}

	private function expectDeleted( required struct ctx, required string dir, required array keys ) {
		var listing = s3ListBucket( bucketName=arguments.ctx.bucket, prefix=arguments.dir & "/" );
		expect( listing.recordCount ).toBe( 0 );
		expect( s3Exists( bucketName=arguments.ctx.bucket, objectName=arguments.dir ) ).toBeFalse();
		expect( s3Exists( bucketName=arguments.ctx.bucket, objectName=arguments.keys[ 1 ] ) ).toBeFalse();
		expect( s3Exists( bucketName=arguments.ctx.bucket, objectName=arguments.keys[ arrayLen( arguments.keys ) ] ) ).toBeFalse();
	}
}
