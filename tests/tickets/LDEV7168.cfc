/**
 * LDEV-7168: aws-cfml compatible component org.lucee.extension.s3.S3Client
 * https://luceeserver.atlassian.net/browse/LDEV-7168
 *
 * Runs against the S3 compatible server from S3_CUSTOM_* (MinIO in the CI) and, if available, against AWS
 * (S3_AMAZON_ACCESS_KEY_ID / S3_AMAZON_SECRET_KEY).
 */
import java.lang.System;

component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function beforeAll() {
		// earlier tests in the same JVM may have set application settings, the component must not depend on them
		application action="update" s3={};
	}

	private struct function custom() {
		var env = server.system.environment;
		return { key: env.S3_CUSTOM_ACCESS_KEY_ID ?: "", secret: env.S3_CUSTOM_SECRET_KEY ?: "", host: env.S3_CUSTOM_HOST ?: "", region: env.S3_CUSTOM_REGION ?: "us-east-1" };
	}

	private boolean function noCustom() {
		var c = custom();
		return !len( c.key ) || !len( c.secret ) || !len( c.host );
	}

	private struct function amazon() {
		var env = server.system.environment;
		return { key: env.S3_AMAZON_ACCESS_KEY_ID ?: ( env.S3_ACCESS_KEY_ID ?: "" ), secret: env.S3_AMAZON_SECRET_KEY ?: ( env.S3_SECRET_KEY ?: "" ) };
	}

	private boolean function noAmazon() {
		var c = amazon();
		return !len( c.key ) || !len( c.secret );
	}

	private boolean function isLocal( required string host ) {
		return reFindNoCase( "^(localhost|127\.0\.0\.1)(:|$)", arguments.host ) > 0;
	}

	private any function client( struct extra = {} ) {
		var c = custom();
		var args = { awsKey: c.key, awsSecretKey: c.secret, defaultRegion: c.region, host: c.host, useSSL: !isLocal( c.host ) };
		structAppend( args, arguments.extra, true );
		return new org.lucee.extension.s3.S3Client( argumentCollection = args );
	}

	private string function scheme() {
		return isLocal( custom().host ) ? "http://" : "https://";
	}

	private string function newBucket( required any s3, required string name ) {
		var b = "ldev7168-" & lcase( arguments.name ) & "-" & lcase( left( createUUID(), 8 ) );
		var r = arguments.s3.createBucket( Bucket = b );
		expect( r.statusCode ).toBe( "200" );
		return b;
	}

	private void function dropBucket( required any s3, required string bucket ) {
		try {
			var list = arguments.s3.listBucketObjectVersions( Bucket = arguments.bucket );
			var keys = [];
			if ( list.statusCode == 200 && isStruct( list.data ) ) {
				for ( var kind in [ "Version", "DeleteMarker" ] ) {
					if ( !list.data.keyExists( kind ) ) continue;
					var entries = isArray( list.data[ kind ] ) ? list.data[ kind ] : [ list.data[ kind ] ];
					for ( var v in entries ) keys.append( { ObjectKey: v.Key, VersionId: v.VersionId } );
				}
			}
			if ( list.statusCode != 200 ) {
				var plain = arguments.s3.listBucket( Bucket = arguments.bucket );
				if ( plain.statusCode == 200 && plain.data.keyExists( "Contents" ) ) {
					for ( var c in plain.data.Contents ) keys.append( c.Key );
				}
			}
			if ( keys.len() ) arguments.s3.deleteMultipleObjects( Bucket = arguments.bucket, ObjectKeys = keys, Quiet = true );
			arguments.s3.deleteBucket( Bucket = arguments.bucket );
		}
		catch ( any e ) {
			systemOutput( "LDEV-7168 cleanup of [#arguments.bucket#] failed: " & e.message, true );
		}
	}

	function run( testResults, testBox ) {
		describe( title = "LDEV-7168: S3Client constructor", body = function() {
			it( title = "only one of awsKey and awsSecretKey throws", body = function() {
				expect( function() {
					new org.lucee.extension.s3.S3Client( awsKey = "abc" );
				} ).toThrow();
				expect( function() {
					new org.lucee.extension.s3.S3Client( awsSecretKey = "abc" );
				} ).toThrow();
			} );
			it( title = "presigned URLs are returned without scheme, expire in seconds and use presignCredentials", body = function() {
				var s3 = new org.lucee.extension.s3.S3Client( awsKey = "AKIAEXAMPLE", awsSecretKey = "secret", defaultRegion = "us-east-1" );
				var signed = s3.generatePresignedURL( Bucket = "my-bucket", ObjectKey = "a b/c.txt", Expires = 600 );
				expect( signed ).toInclude( "my-bucket.s3.amazonaws.com/a%20b/c.txt?" );
				expect( left( signed, 4 ) ).notToBe( "http" );
				expect( signed ).toInclude( "X-Amz-Expires=600" );
				expect( signed ).toInclude( "AKIAEXAMPLE" );

				var other = new org.lucee.extension.s3.S3Client( awsKey = "AKIAEXAMPLE", awsSecretKey = "secret", defaultRegion = "eu-central-1", presignCredentials = { accessKey: "AKIALONGTERM", secretKey: "x" } );
				var signed2 = other.generatePresignedURL( Bucket = "my-bucket", ObjectKey = "a.txt" );
				expect( signed2 ).toInclude( "my-bucket.s3.eu-central-1.amazonaws.com/a.txt?" );
				expect( signed2 ).toInclude( "AKIALONGTERM" );
				expect( signed2 ).notToInclude( "AKIAEXAMPLE" );

				var withToken = s3.generatePresignedURL( Bucket = "my-bucket", ObjectKey = "a.txt", awsCredentials = { awsKey: "ASIATEMP", awsSecretKey: "s", token: "tok" } );
				expect( withToken ).toInclude( "X-Amz-Security-Token=tok" );

				var part = s3.generatePresignedURLForPart( Bucket = "my-bucket", Key = "big.bin", partNumber = 2, uploadId = "abc" );
				expect( part ).toInclude( "partNumber=2" );
				expect( part ).toInclude( "uploadId=abc" );
				expect( function() {
					s3.generatePresignedURLForPart( Bucket = "my-bucket", Key = "big.bin", partNumber = 2, uploadId = "abc", VersionId = "v1" );
				} ).toThrow();
			} );
			it( title = "an invalid bucket setting throws", body = function() {
				var s3 = new org.lucee.extension.s3.S3Client( awsKey = "AKIAEXAMPLE", awsSecretKey = "secret", defaultRegion = "us-east-1" );
				expect( function() {
					s3.getBucketSetting( Bucket = "my-bucket", Setting = "nonsense" );
				} ).toThrow();
			} );
		} );

		describe( title = "LDEV-7168: S3Client against an S3 compatible server", skip = noCustom(), body = function() {

			it( title = "object round trip: putObject, getObject, getObjectMetadata, copyObject, deleteObject", body = function() {
				var s3 = client();
				var b = newBucket( s3, "rt" );
				try {
					var r = s3.putObject( Bucket = b, ObjectKey = "dir/hello.txt", FileContent = "hello wörld", ContentType = "text/plain", Metadata = { "color": "blue" } );
					expect( r.statusCode ).toBe( "200" );
					expect( r ).toHaveKey( "responseHeaders" );
					expect( r ).toHaveKey( "responseTime" );
					expect( r ).toHaveKey( "host" );
					expect( r.responseHeaders ).toHaveKey( "ETag" );

					r = s3.getObject( Bucket = b, ObjectKey = "dir/hello.txt" );
					expect( r.statusCode ).toBe( "200" );
					expect( r.rawData ).toBe( "hello wörld" );

					r = s3.getObject( Bucket = b, ObjectKey = "dir/hello.txt", Charset = "utf-8" );
					expect( r.rawData ).toBe( "hello wörld" );

					s3.putObject( Bucket = b, ObjectKey = "bin.dat", FileContent = charsetDecode( "abc", "utf-8" ), ContentType = "application/octet-stream" );
					r = s3.getObject( Bucket = b, ObjectKey = "bin.dat" );
					expect( isBinary( r.rawData ) ).toBeTrue();

					r = s3.getObjectMetadata( Bucket = b, ObjectKey = "dir/hello.txt" );
					expect( r.statusCode ).toBe( "200" );
					expect( r.responseHeaders[ "x-amz-meta-color" ] ).toBe( "blue" );
					expect( r.responseHeaders[ "Content-Type" ] ).toInclude( "text/plain" );

					r = s3.copyObject( SourceBucket = b, SourceObjectKey = "dir/hello.txt", DestinationBucket = b, DestinationObjectKey = "copy.txt" );
					expect( r.statusCode ).toBe( "200" );
					expect( r.data ).toHaveKey( "ETag" );
					expect( r.data ).toHaveKey( "LastModified" );
					r = s3.getObjectMetadata( Bucket = b, ObjectKey = "copy.txt" );
					expect( r.responseHeaders[ "x-amz-meta-color" ] ).toBe( "blue" );

					r = s3.deleteObject( Bucket = b, ObjectKey = "copy.txt" );
					expect( r.statusCode ).toBe( "204" );
				}
				finally {
					dropBucket( s3, b );
				}
			} );

			it( title = "listings: listBuckets, listBucket (Contents array, MaxKeys, Marker), listBucketV2 (continuation)", body = function() {
				var s3 = client();
				var b = newBucket( s3, "ls" );
				try {
					for ( var i = 1; i <= 3; i++ ) s3.putObject( Bucket = b, ObjectKey = "k#i#.txt", FileContent = "#i#" );

					var r = s3.listBuckets();
					expect( r.statusCode ).toBe( "200" );
					var names = [];
					var buckets = r.data.Buckets.Bucket ?: r.data.Buckets;
					if ( !isArray( buckets ) ) buckets = [ buckets ];
					for ( var x in buckets ) names.append( x.Name );
					expect( names ).toInclude( b );

					r = s3.listBucket( Bucket = b, MaxKeys = 1 );
					expect( r.statusCode ).toBe( "200" );
					expect( isArray( r.data.Contents ) ).toBeTrue();
					expect( r.data.Contents.len() ).toBe( 1 );
					expect( r.data.Contents[ 1 ].Key ).toBe( "k1.txt" );
					expect( r.data.IsTruncated ).toBe( "true" );

					r = s3.listBucket( Bucket = b, Marker = "k1.txt" );
					expect( r.data.Contents.len() ).toBe( 2 );
					expect( r.data.Contents[ 1 ].Key ).toBe( "k2.txt" );

					r = s3.listBucketV2( Bucket = b, MaxKeys = 2 );
					expect( r.data.Contents.len() ).toBe( 2 );
					expect( r.data ).toHaveKey( "NextContinuationToken" );
					var r2 = s3.listBucketV2( Bucket = b, ContinuationToken = r.data.NextContinuationToken );
					expect( r2.data.Contents.len() ).toBe( 1 );
					expect( r2.data.Contents[ 1 ].Key ).toBe( "k3.txt" );

					r = s3.listBucketV2( Bucket = b, Marker = "k2.txt" );
					expect( r.data.Contents.len() ).toBe( 1 );
				}
				finally {
					dropBucket( s3, b );
				}
			} );

			it( title = "a bucket with a path puts the path in front of the keys", body = function() {
				var s3 = client();
				var b = newBucket( s3, "path" );
				try {
					var r = s3.putObject( Bucket = b & "/reports/2026/", ObjectKey = "a.txt", FileContent = "x" );
					expect( r.statusCode ).toBe( "200" );
					r = s3.listBucket( Bucket = b );
					expect( r.data.Contents[ 1 ].Key ).toBe( "reports/2026/a.txt" );
					r = s3.getObject( Bucket = b & "/reports/2026", ObjectKey = "a.txt" );
					expect( toString( r.rawData ) ).toBe( "x" );
					r = s3.listBucket( Bucket = b & "/reports" );
					expect( r.data.Contents.len() ).toBe( 1 );
				}
				finally {
					dropBucket( s3, b );
				}
			} );

			it( title = "errors do not throw, error.Code and data.Code are set, the listener is called except for 404", body = function() {
				var calls = [];
				var s3 = client( { errorListener: function( info ) {
					calls.append( info );
				} } );
				var b = newBucket( s3, "err" );
				try {
					var r = s3.getObject( Bucket = b, ObjectKey = "missing.txt" );
					expect( r.statusCode ).toBe( "404" );
					expect( r.error.Code ).toBe( "NoSuchKey" );
					expect( r.data.Code ).toBe( "NoSuchKey" );
					expect( r.error ).toHaveKey( "Message" );

					r = s3.getObjectMetadata( Bucket = b, ObjectKey = "missing.txt" );
					expect( r.statusCode ).toBe( "404" );
					expect( r.error.Code ).toBe( "NotFound" );
					expect( r.data.Code ).toBe( "NotFound" );

					r = s3.getBucketAccess( Bucket = b & "-missing" );
					expect( r.statusCode ).toBe( "404" );
					expect( r.error.Code ).toBe( "NoSuchBucket" );
					expect( calls.len() ).toBe( 0 );

					var c = custom();
					r = s3.getObject( Bucket = b, ObjectKey = "missing.txt", awsCredentials = { awsKey: c.key, awsSecretKey: "wrong-secret" } );
					expect( r.statusCode ).toBe( "403" );
					expect( len( r.error.Code ) ).toBeGT( 0 );
					expect( calls.len() ).toBe( 1 );
					expect( calls[ 1 ].operation ).toBe( "getObject" );
					expect( calls[ 1 ].statusCode ).toBe( 403 );
					expect( calls[ 1 ].bucketName ).toBe( b );
					expect( calls[ 1 ].objectName ).toBe( "missing.txt" );

					// a failing listener never changes the response
					var s3b = client( { errorListener: function( info ) {
						throw "boom";
					} } );
					r = s3b.getObject( Bucket = b, ObjectKey = "missing.txt", awsCredentials = { awsKey: c.key, awsSecretKey: "wrong-secret" } );
					expect( r.statusCode ).toBe( "403" );

					// a connection error returns 500
					var dead = new org.lucee.extension.s3.S3Client( awsKey = "a", awsSecretKey = "b", host = "127.0.0.1:1", useSSL = false );
					r = dead.getObject( Bucket = b, ObjectKey = "x" );
					expect( r.statusCode ).toBe( "500" );
					expect( r.error.Code ).toBe( "" );
				}
				finally {
					dropBucket( s3, b );
				}
			} );

			it( title = "presigned GET with response overrides and presigned PUT", body = function() {
				var s3 = client();
				var b = newBucket( s3, "pre" );
				try {
					s3.putObject( Bucket = b, ObjectKey = "p.txt", FileContent = "presigned" );
					var purl = scheme() & s3.generatePresignedURL( Bucket = b, ObjectKey = "p.txt", Expires = 60, queryParams = { "response-content-disposition": "attachment; filename=x.txt" } );
					http url = purl result = "local.res";
					expect( listFirst( res.statuscode, " " ) ).toBe( "200" );
					expect( res.filecontent ).toBe( "presigned" );
					expect( res.responseheader[ "Content-Disposition" ] ).toBe( "attachment; filename=x.txt" );

					var putUrl = scheme() & s3.generatePresignedURL( Bucket = b, ObjectKey = "up.txt", method = "PUT" );
					http url = putUrl method = "put" result = "local.res2" {
						httpparam type = "body" value = "uploaded";
					}
					expect( listFirst( res2.statuscode, " " ) ).toBe( "200" );
					expect( toString( s3.getObject( Bucket = b, ObjectKey = "up.txt" ).rawData ) ).toBe( "uploaded" );

					var shortUrl = scheme() & s3.generatePresignedURL( Bucket = b, ObjectKey = "p.txt", Expires = 1 );
					sleep( 2500 );
					http url = shortUrl result = "local.res3";
					expect( listFirst( res3.statuscode, " " ) ).toBe( "403" );
				}
				finally {
					dropBucket( s3, b );
				}
			} );

			it( title = "multipart: createMultipartUpload, putPart, presigned part, listMultipartUploads, completeMultipartUpload", body = function() {
				var s3 = client();
				var b = newBucket( s3, "mp" );
				try {
					var r = s3.createMultipartUpload( Bucket = b, Key = "big.bin" );
					expect( r.statusCode ).toBe( "200" );
					var uploadId = r.data.UploadId;
					expect( len( uploadId ) ).toBeGT( 0 );

					r = s3.listMultipartUploads( Bucket = b, Prefix = "big.bin" );
					expect( r.statusCode ).toBe( "200" );
					// older MinIO versions do not list the uploads
					if ( isStruct( r.data ) && r.data.keyExists( "Upload" ) ) expect( serializeJSON( r.data ) ).toInclude( uploadId );

					var part1 = charsetDecode( repeatString( "a", 5 * 1024 * 1024 ), "utf-8" );
					r = s3.putPart( Bucket = b, Key = "big.bin", UploadId = uploadId, PartNumber = 1, body = part1 );
					expect( r.statusCode ).toBe( "200" );
					var etag1 = r.responseHeaders.ETag;

					var partUrl = scheme() & s3.generatePresignedURLForPart( Bucket = b, Key = "big.bin", partNumber = 2, uploadId = uploadId );
					http url = partUrl method = "put" result = "local.res" {
						httpparam type = "body" value = "tail";
					}
					expect( listFirst( res.statuscode, " " ) ).toBe( "200" );
					var etag2 = res.responseheader.ETag;

					r = s3.completeMultipartUpload( Bucket = b, Key = "big.bin", UploadId = uploadId, Parts = [ { PartNumber: 1, ETag: etag1 }, { PartNumber: 2, ETag: etag2 } ] );
					expect( r.statusCode ).toBe( "200" );
					r = s3.getObjectMetadata( Bucket = b, ObjectKey = "big.bin" );
					expect( r.responseHeaders[ "Content-Length" ] ).toBe( 5 * 1024 * 1024 + 4 );
				}
				finally {
					dropBucket( s3, b );
				}
			} );

			it( title = "deleteMultipleObjects with and without Quiet", body = function() {
				var s3 = client();
				var b = newBucket( s3, "dm" );
				try {
					for ( var i = 1; i <= 3; i++ ) s3.putObject( Bucket = b, ObjectKey = "d#i#.txt", FileContent = "#i#" );
					var r = s3.deleteMultipleObjects( Bucket = b, ObjectKeys = [ "d1.txt", { ObjectKey: "d2.txt" } ] );
					expect( r.statusCode ).toBe( "200" );
					expect( r.data ).toHaveKey( "Deleted" );
					r = s3.deleteMultipleObjects( Bucket = b, ObjectKeys = [ "d3.txt" ], Quiet = true );
					expect( r.statusCode ).toBe( "200" );
					expect( r.data ).notToHaveKey( "Deleted" );
					r = s3.listBucket( Bucket = b );
					expect( r.data ).notToHaveKey( "Contents" );
				}
				finally {
					dropBucket( s3, b );
				}
			} );

			it( title = "object tagging, ACL and bucket settings", body = function() {
				var s3 = client();
				var b = newBucket( s3, "tag" );
				try {
					s3.putObject( Bucket = b, ObjectKey = "t.txt", FileContent = "t" );
					var r = s3.putObjectTagging( Bucket = b, ObjectKey = "t.txt", TaggingConfiguration = '<Tagging><TagSet><Tag><Key>env</Key><Value>test</Value></Tag></TagSet></Tagging>' );
					expect( r.statusCode ).toBe( "200" );
					r = s3.getObjectTagging( Bucket = b, ObjectKey = "t.txt" );
					expect( r.statusCode ).toBe( "200" );
					expect( serializeJSON( r.data ) ).toInclude( "env" );
					r = s3.deleteObjectTagging( Bucket = b, ObjectKey = "t.txt" );
					expect( r.statusCode ).toBe( "204" );

					r = s3.getObjectAcl( Bucket = b, ObjectKey = "t.txt" );
					expect( r.statusCode ).toBe( "200" );
					expect( r.data ).toHaveKey( "Owner" );

					r = s3.getBucketSetting( Bucket = b, Setting = "versioning" );
					expect( r.statusCode ).toBe( "200" );
					r = s3.getBucketSetting( Bucket = b, Setting = "location" );
					expect( r.statusCode ).toBe( "200" );

					r = s3.getBucketAccess( Bucket = b );
					expect( r.statusCode ).toBe( "200" );

					// older S3 compatible servers (the MinIO image of the CI) answer 501 NotImplemented
					r = s3.listBucketObjectVersions( Bucket = b );
					expect( [ "200", "501" ] ).toInclude( r.statusCode );
					if ( r.statusCode == 501 ) expect( r.error.Code ).toBe( "NotImplemented" );
				}
				finally {
					dropBucket( s3, b );
				}
			} );

			it( title = "getFormPostParams works for a browser style POST", body = function() {
				var s3 = client();
				var b = newBucket( s3, "form" );
				try {
					var fields = s3.getFormPostParams( Bucket = b, ObjectKey = "form.txt", MaxSize = 1000, Expires = 300 );
					var names = fields.map( function( f ) {
						return f.name;
					} );
					for ( var n in [ "key", "Policy", "X-Amz-Signature", "X-Amz-Algorithm", "X-Amz-Credential", "X-Amz-Date" ] ) {
						expect( names ).toInclude( n );
					}
					var c = custom();
					var file = getTempFile( getTempDirectory(), "ldev7168", "txt" );
					fileWrite( file, "posted" );
					http url = scheme() & c.host & "/" & b method = "post" multipart = true result = "local.res" {
						for ( var f in fields ) httpparam type = "formfield" name = f.name value = f.value;
						httpparam type = "file" name = "file" file = file;
					}
					fileDelete( file );
					expect( listFirst( res.statuscode, " " ) ).toBeBetween( 200, 204 );
					expect( toString( s3.getObject( Bucket = b, ObjectKey = "form.txt" ).rawData ) ).toBe( "posted" );
				}
				finally {
					dropBucket( s3, b );
				}
			} );

			it( title = "without keys the default credential chain is used, not the application settings", body = function() {
				var c = custom();
				var env = server.system.environment;
				if ( len( env.AWS_ACCESS_KEY_ID ?: "" ) ) return;
				var b = "";
				var s3 = client();
				try {
					b = newBucket( s3, "chain" );
					s3.putObject( Bucket = b, ObjectKey = "c.txt", FileContent = "c" );
					var chainClient = client( { awsKey: "", awsSecretKey: "" } );

					// the application settings hold valid keys, the component must not use them
					var settings = { accessKeyId: c.key, awsSecretKey: c.secret, host: ( isLocal( c.host ) ? "http://" : "" ) & c.host, pathStyleAccess: true };
					application action="update" s3=settings;
					try {
						var r = chainClient.getObject( Bucket = b, ObjectKey = "c.txt" );
						expect( r.statusCode ).toBe( "500" );
					}
					finally {
						application action="update" s3={};
					}

					System::setProperty( "aws.accessKeyId", c.key );
					System::setProperty( "aws.secretAccessKey", c.secret );
					try {
						var r2 = chainClient.getObject( Bucket = b, ObjectKey = "c.txt" );
						expect( r2.statusCode ).toBe( "200" );
						expect( toString( r2.rawData ) ).toBe( "c" );
					}
					finally {
						System::clearProperty( "aws.accessKeyId" );
						System::clearProperty( "aws.secretAccessKey" );
					}
				}
				finally {
					if ( len( b ) ) dropBucket( s3, b );
				}
			} );
		} );

		describe( title = "LDEV-7168: S3Client against AWS", skip = noAmazon(), body = function() {
			it( title = "put, get, head, presigned GET and delete", body = function() {
				application action="update" s3={};
				var c = amazon();
				var s3 = new org.lucee.extension.s3.S3Client( awsKey = c.key, awsSecretKey = c.secret, defaultRegion = "us-east-1" );
				var b = "ldev7168-aws-" & lcase( left( createUUID(), 8 ) );
				var r = s3.createBucket( Bucket = b );
				expect( r.statusCode ).toBe( "200" );
				try {
					r = s3.putObject( Bucket = b, ObjectKey = "a.txt", FileContent = "aws", ContentType = "text/plain" );
					expect( r.statusCode ).toBe( "200" );
					r = s3.getObject( Bucket = b, ObjectKey = "a.txt" );
					expect( r.rawData ).toBe( "aws" );
					r = s3.getObjectMetadata( Bucket = b, ObjectKey = "a.txt" );
					expect( r.statusCode ).toBe( "200" );
					r = s3.getObject( Bucket = b, ObjectKey = "missing.txt" );
					expect( r.statusCode ).toBe( "404" );
					expect( r.error.Code ).toBe( "NoSuchKey" );
					var purl = "https://" & s3.generatePresignedURL( Bucket = b, ObjectKey = "a.txt" );
					http url = purl result = "local.res";
					expect( listFirst( res.statuscode, " " ) ).toBe( "200" );
					r = s3.deleteObject( Bucket = b, ObjectKey = "a.txt" );
					expect( r.statusCode ).toBe( "204" );
				}
				finally {
					s3.deleteObject( Bucket = b, ObjectKey = "a.txt" );
					s3.deleteBucket( Bucket = b );
				}
			} );
		} );
	}
}
