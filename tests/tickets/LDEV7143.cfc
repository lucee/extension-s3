/**
 * LDEV-7143: multipart upload functions (s3CreateMultipartUpload, s3CompleteMultipartUpload, s3AbortMultipartUpload,
 * s3ListMultipartUploads, s3ListParts) and presigned URLs for the parts (s3GeneratePresignedURL uploadId / partNumber).
 * https://luceeserver.atlassian.net/browse/LDEV-7143
 *
 * Runs against the S3 compatible server from the S3_CUSTOM_* environment variables (MinIO in the CI).
 */
import java.lang.System;

component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	variables.MiB = 1024 * 1024;

	function run( testResults, testBox ) {

		describe( title="LDEV-7143: multipart uploads with presigned part URLs", skip=!CustomS3::isSupported(), body=function() {

			beforeEach( function() {
				ctx = CustomS3::prepare( "7143" );
			});

			afterEach( function() {
				CustomS3::cleanup( ctx );
			});

			it( title="create, upload the parts with presigned URLs, complete", body=function() {
				var obj = CustomS3::key( ctx, "big.txt" );
				var uploadId = s3CreateMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, mimeType="text/x-ldev7143",
					metadata={ "owner": "42" } );
				expect( uploadId ).notToBeEmpty();

				var part1 = repeatString( "a", 5 * MiB );
				var part2 = "the end";
				var parts = [];
				// uploaded in reverse order, complete sorts them
				arrayPrepend( parts, { partNumber: 2, eTag: putPart( obj, uploadId, 2, part2 ) } );
				arrayPrepend( parts, { "ETag": putPart( obj, uploadId, 1, part1 ), "partNumber": 1 } );
				arrayReverse( parts );

				var res = s3CompleteMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId=uploadId, parts=parts );
				expect( res.bucketName ).toBe( ctx.bucket );
				expect( res.objectName ).toBe( obj );
				expect( res.eTag ).toInclude( "-2" );
				expect( res ).toHaveKey( "versionId" );
				expect( res ).toHaveKey( "location" );

				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeTrue();
				expect( hash( s3Read( bucketName=ctx.bucket, objectName=obj ) ) ).toBe( hash( part1 & part2 ) );
				var md = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj );
				expect( md.contentType ).toBe( "text/x-ldev7143" );
				expect( md.metadata.owner ).toBe( "42" );

				// the upload is gone
				expectError( function() {
					s3CompleteMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId=uploadId, parts=parts );
				}, "NoSuchUpload" );
			});

			it( title="list uploads and parts (paged), abort", body=function() {
				var obj = CustomS3::key( ctx, "aborted.bin" );
				var ids = [];
				var pending = CustomS3::key( ctx, "pending.bin" );
				for ( var i = 1; i <= 3; i++ ) {
					// several uploads of the same key (some servers only list the uploads of an exact key, not of any prefix)
					arrayAppend( ids, s3CreateMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=pending ) );
				}
				var uploadId = s3CreateMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj );
				for ( var nr = 1; nr <= 3; nr++ ) putPart( obj, uploadId, nr, "part " & nr );

				System::setProperty( "lucee.s3.listUploadsPageSize", "2" );
				System::setProperty( "lucee.s3.listPartsPageSize", "2" );
				try {
					var uploads = s3ListMultipartUploads( bucketNameOrPath=ctx.bucket, prefix=pending );
					expect( uploads.recordCount ).toBe( 3 );
					expect( arrayToList( arrayRemoveDuplicates( queryColumnData( uploads, "objectName" ) ) ) ).toBe( pending );
					expect( uploads.columnList ).toInclude( "UPLOADID" );
					for ( var id in ids ) expect( queryColumnData( uploads, "uploadId" ) ).toInclude( id );
					expect( isDate( uploads.initiated[ 1 ] ) ).toBeTrue();

					expect( s3ListMultipartUploads( bucketNameOrPath=ctx.bucket, prefix=pending, maxResults=1 ).recordCount ).toBe( 1 );

					var parts = s3ListParts( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId=uploadId );
					expect( parts.recordCount ).toBe( 3 );
					expect( arrayToList( queryColumnData( parts, "partNumber" ) ) ).toBe( "1,2,3" );
					expect( parts.size[ 1 ] ).toBe( 6 );
					expect( parts.eTag[ 1 ] ).notToBeEmpty();
					expect( s3ListParts( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId=uploadId, maxResults=2 ).recordCount ).toBe( 2 );
				}
				finally {
					System::clearProperty( "lucee.s3.listUploadsPageSize" );
					System::clearProperty( "lucee.s3.listPartsPageSize" );
				}

				s3AbortMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId=uploadId );
				for ( var i = 1; i <= 3; i++ ) {
					s3AbortMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=pending, uploadId=ids[ i ] );
				}
				expect( s3ListMultipartUploads( bucketNameOrPath=ctx.bucket, prefix=pending ).recordCount ).toBe( 0 );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();

				// a second abort: Amazon S3 answers NoSuchUpload, some S3 compatible servers (current MinIO versions)
				// accept aborting an upload that is already gone
				var msg = "";
				try {
					s3AbortMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId=uploadId );
				}
				catch ( any e ) {
					msg = e.message & " " & ( e.detail ?: "" );
				}
				if ( len( trim( msg ) ) ) expect( msg ).toInclude( "NoSuchUpload" );
				s3AbortMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId=uploadId, ignoreMissing=true );
			});

			it( title="a part smaller than 5 MiB (not the last) is rejected by complete", body=function() {
				var obj = CustomS3::key( ctx, "small.bin" );
				var uploadId = s3CreateMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj );
				var parts = [ { partNumber: 1, eTag: putPart( obj, uploadId, 1, "small" ) }, { partNumber: 2, eTag: putPart( obj, uploadId, 2, "small" ) } ];
				expectError( function() {
					s3CompleteMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId=uploadId, parts=parts );
				}, "EntityTooSmall" );
				s3AbortMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId=uploadId );
			});

			it( title="a missing bucket is not created", body=function() {
				var missing = "ldev-7143-missing-" & lcase( left( createUUID(), 8 ) );
				var msg = "";
				try {
					s3CreateMultipartUpload( bucketNameOrPath=missing, objectName="x.bin" );
				}
				catch ( any e ) {
					msg = e.message;
				}
				expect( msg ).notToBeEmpty();
				expect( directoryExists( "s3:///" & missing ) ).toBeFalse();
			});

			it( title="presigned part URL: signed uploadId and partNumber, PUT", body=function() {
				var obj = CustomS3::key( ctx, "url.bin" );
				var partUrl = partURL( obj, "abc-123", 7 );
				expect( partUrl ).toMatch( "[?&]uploadId=abc-123(&|$)" );
				expect( partUrl ).toMatch( "[?&]partNumber=7(&|$)" );
				expect( partUrl ).toMatch( "[?&]X-Amz-Signature=" );
				// the default method with an upload id is PUT, PUT is accepted explicitly as well
				S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, httpMethod="put", uploadId="abc-123", partNumber=1 );
			});

			it( title="presigned part URL: invalid combinations throw", body=function() {
				var obj = CustomS3::key( ctx, "invalid.bin" );
				expectError( function() {
					S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId="abc" );
				}, "only be used together" );
				expectError( function() {
					S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, partNumber=1 );
				}, "only be used together" );
				expectError( function() {
					partURL( obj, "abc", 0 );
				}, "partNumber" );
				expectError( function() {
					partURL( obj, "abc", -1 );
				}, "between 1 and 10000" );
				expectError( function() {
					partURL( obj, "abc", 10001 );
				}, "between 1 and 10000" );
				expectError( function() {
					S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, httpMethod="GET", uploadId="abc", partNumber=1 );
				}, "must be PUT" );
				expectError( function() {
					S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, versionId="v1", uploadId="abc", partNumber=1 );
				}, "versionId" );
				expectError( function() {
					S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=obj, cacheControl="no-cache", uploadId="abc", partNumber=1 );
				}, "response header overrides" );
			});

			it( title="complete validates the parts before a request", body=function() {
				var obj = CustomS3::key( ctx, "parts.bin" );
				expectError( function() {
					s3CompleteMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId="abc", parts=[] );
				}, "can not be empty" );
				expectError( function() {
					s3CompleteMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId="abc", parts=[ { eTag: "x" } ] );
				}, "partNumber" );
				expectError( function() {
					s3CompleteMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId="abc", parts=[ { partNumber: 1, eTag: "x" }, { partNumber: 1, eTag: "y" } ] );
				}, "defined twice" );
				expectError( function() {
					s3CompleteMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId="abc", parts=[ { partNumber: 1 } ] );
				}, "no eTag" );
				expectError( function() {
					s3CompleteMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId="abc", parts=[ "x" ] );
				}, "not a struct" );
				expectError( function() {
					s3CompleteMultipartUpload( bucketNameOrPath=ctx.bucket, objectName=obj, uploadId="", parts=[ { partNumber: 1, eTag: "x" } ] );
				}, "upload id is required" );
			});
		});
	}

	private string function partURL( required string obj, required string uploadId, required numeric partNumber ) {
		return S3GeneratePresignedURL( bucketNameOrPath=ctx.bucket, objectName=arguments.obj, expire=dateAdd( "n", 10, now() ),
			uploadId=arguments.uploadId, partNumber=arguments.partNumber );
	}

	/** uploads a part with its presigned URL (like a browser would) and returns the ETag header */
	private string function putPart( required string obj, required string uploadId, required numeric partNumber, required string body ) {
		var partUrl = partURL( arguments.obj, arguments.uploadId, arguments.partNumber );
		http method="PUT" url=partUrl result="local.rsp" timeout=60 {
			httpparam type="body" value=arguments.body;
		}
		expect( rsp.status_code ).toBe( 200, rsp.fileContent );
		var etag = rsp.responseHeader.ETag ?: "";
		expect( etag ).notToBeEmpty();
		return etag;
	}

	private function expectError( required function fn, required string text ) {
		var msg = "";
		try {
			arguments.fn();
		}
		catch ( any e ) {
			msg = e.message & " " & ( e.detail ?: "" );
		}
		expect( len( trim( msg ) ) ).toBeGT( 0, "no exception, expected one with [#arguments.text#]" );
		expect( msg ).toInclude( arguments.text );
	}
}
