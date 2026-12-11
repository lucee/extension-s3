/**
 * LDEV-7146: per call cache control (cacheTimeout, cache), one cache per credentials and host for all cache
 * lifetimes, the application setting "cache" as default lifetime, and a per call request timeout (requestTimeout).
 * https://luceeserver.atlassian.net/browse/LDEV-7146
 *
 * The cache specs run against the S3 compatible server from the S3_CUSTOM_* environment variables (MinIO in the CI),
 * the request timeout specs use a local socket that accepts the connection but never answers (no network needed).
 */
import java.net.InetAddress;
import java.net.ServerSocket;

component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {

		describe( title="LDEV-7146: cacheTimeout and cache", skip=!CustomS3::isSupported(), body=function() {

			beforeEach( function() {
				ctx = CustomS3::prepare( "7146" );
			});

			afterEach( function() {
				CustomS3::cleanup( ctx );
			});

			it( title="cacheTimeout=0 and cache=false see a change made outside of the extension", body=function() {
				var obj = CustomS3::key( ctx, "outside.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello" );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj, timeout=60000 ) ).toBeTrue();

				deleteOutside( obj );

				// the answer of the cache (lifetime 60 s)
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj, timeout=60000 ) ).toBeTrue();
				// no cache: the answer of S3
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj, timeout=60000, cacheTimeout=0 ) ).toBeFalse();
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello" );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj, timeout=60000 ) ).toBeTrue();
				deleteOutside( obj );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj, timeout=60000, cache=false ) ).toBeFalse();
			});

			it( title="a write or delete is seen by calls with a different cache lifetime", body=function() {
				var obj = CustomS3::key( ctx, "lifetimes.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello" );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj, timeout=60000 ) ).toBeTrue();
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj, cacheTimeout=30000 ) ).toBeTrue();

				// default lifetime
				s3Delete( bucketName=ctx.bucket, objectName=obj );

				expect( s3Exists( bucketName=ctx.bucket, objectName=obj, timeout=60000 ) ).toBeFalse();
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj, cacheTimeout=30000 ) ).toBeFalse();
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();

				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello", timeout=5000 );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj, timeout=60000 ) ).toBeTrue();
				expect( s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, cacheTimeout=30000 ).size ).toBe( 5 );
			});

			it( title="the application setting cache is the default lifetime", body=function() {
				var obj = CustomS3::key( ctx, "app.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello" );
				// lifetime 3 s from the application setting
				expect( appExists( obj, 3 ) ).toBeTrue();
				deleteOutside( obj );
				expect( appExists( obj, 3 ) ).toBeTrue( "the answer should come from the cache" );
				sleep( 3500 );
				// with the default lifetime (10 s) the cached answer would still be served
				expect( appExists( obj, 3 ) ).toBeFalse( "the application setting cache was not used" );
			});

			it( title="requestTimeout limits every request of a listing, not the sum", body=function() {
				var names = [];
				loop from=1 to=20 index="local.i" {
					arrayAppend( names, CustomS3::key( ctx, "page/" & numberFormat( i, "00" ) & ".txt" ) );
				}
				arrayEach( names, function( n ) {
					s3Write( bucketName=ctx.bucket, objectName=n, value="x" );
				}, true );
				var prefix = CustomS3::key( ctx, "page/" );
				// blockfactor=1: one request per object
				var start = getTickCount();
				expect( s3ListBucket( bucketName=ctx.bucket, prefix=prefix, blockfactor=1 ).recordCount ).toBe( 20 );
				var total = getTickCount() - start;
				// well below the duration of all 20 requests, far above the duration of one
				var limit = max( int( total * 0.6 ), 200 );
				var list = s3ListBucket( bucketName=ctx.bucket, prefix=prefix, blockfactor=1, requestTimeout=limit );
				expect( list.recordCount ).toBe( 20, "limit " & limit & " ms, all requests " & total & " ms" );
				// several requests (listing and batch delete) with one limit each
				s3Delete( bucketName=ctx.bucket, objectName=left( prefix, len( prefix ) - 1 ), force=true, requestTimeout=limit );
				expect( s3ListBucket( bucketName=ctx.bucket, prefix=prefix, cacheTimeout=0 ).recordCount ).toBe( 0 );
			});

			it( title="timeout, cacheTimeout and cache do not change the result", body=function() {
				var obj = CustomS3::key( ctx, "same.txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="hello", cacheTimeout=0, cache=false, requestTimeout=30000 );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj, cacheTimeout=0 ) ).toBe( "hello" );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj, requestTimeout=30000 ) ).toBe( "hello" );
				var list = s3ListBucket( bucketName=ctx.bucket, prefix=CustomS3::key( ctx, "" ), cacheTimeout=0, requestTimeout=30000 );
				expect( list.recordCount ).toBe( 1 );
			});
		});

		describe( title="LDEV-7146: requestTimeout", body=function() {

			beforeEach( function() {
				// accepts connections (backlog) but never answers
				variables.sock = new ServerSocket( 0, 50, InetAddress::getByName( "127.0.0.1" ) );
				variables.deadHost = "http://127.0.0.1:" & variables.sock.getLocalPort();
			});

			afterEach( function() {
				variables.sock.close();
			});

			var calls = {
				"s3Exists": function( h ) { return s3Exists( bucketName="ldev7146", objectName="a.txt", accessKeyId="a", secretAccessKey="b", host=h, requestTimeout=300 ); },
				"s3GetMetaData": function( h ) { return s3GetMetaData( bucketNameOrPath="ldev7146", objectName="a.txt", accessKeyId="a", secretAccessKey="b", host=h, requestTimeout=300 ); },
				"s3ListBucket": function( h ) { return s3ListBucket( bucketName="ldev7146", accessKeyId="a", secretAccessKey="b", host=h, requestTimeout=300 ); },
				"s3Read": function( h ) { return s3Read( bucketName="ldev7146", objectName="a.txt", accessKeyId="a", secretAccessKey="b", host=h, requestTimeout=300 ); },
				"s3Write": function( h ) { return s3Write( bucketName="ldev7146", objectName="a.txt", value="x", accessKeyId="a", secretAccessKey="b", host=h, requestTimeout=300 ); },
				"s3Delete": function( h ) { return s3Delete( bucketName="ldev7146", objectName="a.txt", accessKeyId="a", secretAccessKey="b", host=h, requestTimeout=300 ); },
				"s3Copy": function( h ) { return s3Copy( srcBucketName="ldev7146", srcObjectName="a.txt", trgBucketName="ldev7146", trgObjectName="b.txt", accessKeyId="a", secretAccessKey="b", host=h, requestTimeout=300 ); }
			};
			loop collection=calls key="local.name" value="local.fn" {
				it( title="#name#( requestTimeout=300 ) fails in time against an endpoint that never answers", data={ fn: fn }, body=function( data ) {
					var start = getTickCount();
					var msg = "";
					try {
						data.fn( variables.deadHost );
					}
					catch ( any e ) {
						msg = e.message;
					}
					var took = getTickCount() - start;
					expect( len( msg ) ).toBeGT( 0, "no exception" );
					expect( msg ).toInclude( "timed out" );
					// a few requests (region lookup, retries of the operation) each limited to 300 ms
					expect( took ).toBeLT( 5000, "took " & took & " ms: " & msg );
				});
			}
		});
	}

	private boolean function appExists( required string obj, required numeric cacheSeconds ) {
		var res = internalRequest( template: baseURI() & "index.cfm", url: { bucket: ctx.bucket, object: arguments.obj, cache: arguments.cacheSeconds } );
		expect( isJSON( res.filecontent ) ).toBe( true, "no JSON returned: " & res.filecontent );
		var data = deserializeJSON( res.filecontent );
		expect( data ).notToHaveKey( "error" );
		return data.exists;
	}

	private string function baseURI() {
		// the CI maps the tests of the extension to /testAdditional, locally they can be mapped to /test
		var folder = "tickets/LDEV7146/";
		if ( directoryExists( expandPath( "/testAdditional/" & folder ) ) ) return "/testAdditional/" & folder;
		return "/test/" & folder;
	}

	/** deletes the object without the extension, so the cache of the extension does not know about it */
	private function deleteOutside( required string obj ) {
		var rsp = CustomS3::signedRequest( ctx, "DELETE", "/" & ctx.bucket & "/" & arguments.obj );
		expect( left( rsp.status_code, 1 ) ).toBe( "2", "delete failed: " & rsp.status_code & " " & rsp.fileContent );
	}
}
