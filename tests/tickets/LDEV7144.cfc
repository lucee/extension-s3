/**
 * LDEV-7144: s3Copy() / s3Move() of a specific source version (srcVersionId) and the multipart copy of objects
 * larger than the limit of a single copy request.
 * https://luceeserver.atlassian.net/browse/LDEV-7144
 *
 * Runs against the S3 compatible server from the S3_CUSTOM_* environment variables (MinIO in the CI). The multipart
 * copy is tested with a lowered threshold (system properties lucee.s3.multipartCopyThreshold / multipartCopyPartSize)
 * instead of a 5 GiB object.
 */
import java.lang.System;

component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	variables.MIB = 1024 * 1024;

	function run( testResults, testBox ) {

		// the versioning of a bucket is changed, so the version specs need a bucket of their own (not S3_CUSTOM_BUCKET),
		// and a server that supports versioning
		variables.versioningSupported = false;
		if ( CustomS3::isSupported() && !len( CustomS3::getCredentials().BUCKET ) ) {
			var probe = CustomS3::prepare( "7144p" );
			try {
				variables.versioningSupported = CustomS3::enableVersioning( probe ) == 200;
			}
			finally {
				CustomS3::cleanup( probe );
			}
		}

		describe( title="LDEV-7144: srcVersionId", skip=!variables.versioningSupported, body=function() {

			beforeEach( function() {
				ctx = CustomS3::prepare( "7144v" );
				CustomS3::enableVersioning( ctx );
			});

			afterEach( function() {
				CustomS3::cleanup( ctx );
			});

			it( title="s3Copy copies the given version, not the latest", body=function() {
				var src = CustomS3::key( ctx, "src.txt" );
				s3Write( bucketName=ctx.bucket, objectName=src, value="version 1", metadata={ "v": "1" } );
				var v1 = s3GetMetaData( bucketName=ctx.bucket, objectName=src ).versionId;
				s3Write( bucketName=ctx.bucket, objectName=src, value="version 2", metadata={ "v": "2" } );

				var trg = CustomS3::key( ctx, "trg.txt" );
				s3Copy( srcBucketName=ctx.bucket, srcObjectName=src, trgBucketName=ctx.bucket, trgObjectName=trg, srcVersionId=v1 );
				expect( s3Read( bucketName=ctx.bucket, objectName=trg ) ).toBe( "version 1" );
				expect( s3GetMetaData( bucketName=ctx.bucket, objectName=trg ).metadata.v ).toBe( "1" );

				// with new metadata the metadata of that version is the base
				var trg2 = CustomS3::key( ctx, "trg2.txt" );
				s3Copy( srcBucketName=ctx.bucket, srcObjectName=src, trgBucketName=ctx.bucket, trgObjectName=trg2, srcVersionId=v1, headers={ "Content-Language": "de" } );
				var md = s3GetMetaData( bucketName=ctx.bucket, objectName=trg2 );
				expect( s3Read( bucketName=ctx.bucket, objectName=trg2 ) ).toBe( "version 1" );
				expect( md.metadata.v ).toBe( "1" );

				// without the version: the latest
				var trg3 = CustomS3::key( ctx, "trg3.txt" );
				s3Copy( srcBucketName=ctx.bucket, srcObjectName=src, trgBucketName=ctx.bucket, trgObjectName=trg3 );
				expect( s3Read( bucketName=ctx.bucket, objectName=trg3 ) ).toBe( "version 2" );
			});

			it( title="s3Move with srcVersionId moves that version", body=function() {
				var src = CustomS3::key( ctx, "msrc.txt" );
				s3Write( bucketName=ctx.bucket, objectName=src, value="version 1" );
				var v1 = s3GetMetaData( bucketName=ctx.bucket, objectName=src ).versionId;
				s3Write( bucketName=ctx.bucket, objectName=src, value="version 2" );
				var trg = CustomS3::key( ctx, "mtrg.txt" );
				s3Move( srcBucketName=ctx.bucket, srcObjectName=src, trgBucketName=ctx.bucket, trgObjectName=trg, srcVersionId=v1 );
				expect( s3Read( bucketName=ctx.bucket, objectName=trg ) ).toBe( "version 1" );
				expect( s3Exists( bucketName=ctx.bucket, objectName=src ) ).toBeFalse();
			});

			it( title="an unknown version fails", body=function() {
				var src = CustomS3::key( ctx, "x.txt" );
				s3Write( bucketName=ctx.bucket, objectName=src, value="x" );
				expect( function() {
					s3Copy( srcBucketName=ctx.bucket, srcObjectName=src, trgBucketName=ctx.bucket, trgObjectName=CustomS3::key( ctx, "y.txt" ), srcVersionId="not-a-version" );
				}).toThrow();
				expect( s3Exists( bucketName=ctx.bucket, objectName=CustomS3::key( ctx, "y.txt" ) ) ).toBeFalse();
			});
		});

		describe( title="LDEV-7144: multipart copy", skip=!CustomS3::isSupported(), body=function() {

			beforeEach( function() {
				ctx = CustomS3::prepare( "7144m" );
				// objects over 6 MiB are copied in parts of 5 MiB
				setProp( "lucee.s3.multipartCopyThreshold", 6 * MIB );
				setProp( "lucee.s3.multipartCopyPartSize", 5 * MIB );
			});

			afterEach( function() {
				setProp( "lucee.s3.multipartCopyThreshold" );
				setProp( "lucee.s3.multipartCopyPartSize" );
				setProp( "lucee.s3.test.multipartCopyFailPart" );
				CustomS3::cleanup( ctx );
			});

			it( title="a 12 MiB object is copied in 3 parts with content, content type and metadata", body=function() {
				var src = CustomS3::key( ctx, "big.bin" );
				var data = bigBinary( 12 * MIB );
				s3Write( bucketName=ctx.bucket, objectName=src, value=data, mimeType="application/x-ldev7144", metadata={ "owner": "42" } );

				var trg = CustomS3::key( ctx, "big-copy.bin" );
				s3Copy( srcBucketName=ctx.bucket, srcObjectName=src, trgBucketName=ctx.bucket, trgObjectName=trg );
				var md = s3GetMetaData( bucketName=ctx.bucket, objectName=trg );
				expect( md.size ).toBe( 12 * MIB );
				expect( md.contentType ).toBe( "application/x-ldev7144" );
				expect( md.metadata.owner ).toBe( "42" );
				expect( etagOf( md ) ).toMatch( "-3$" );
				expect( hash( s3ReadBinary( bucketName=ctx.bucket, objectName=trg ), "SHA-256" ) ).toBe( hash( data, "SHA-256" ) );

				// new metadata is merged into the metadata of the source
				var trg2 = CustomS3::key( ctx, "big-copy2.bin" );
				s3Copy( srcBucketName=ctx.bucket, srcObjectName=src, trgBucketName=ctx.bucket, trgObjectName=trg2, metadata={ "owner": "43" } );
				md = s3GetMetaData( bucketName=ctx.bucket, objectName=trg2 );
				expect( md.metadata.owner ).toBe( "43" );
				expect( md.contentType ).toBe( "application/x-ldev7144" );
			});

			it( title="a small object still uses a single copy", body=function() {
				var src = CustomS3::key( ctx, "small.txt" );
				s3Write( bucketName=ctx.bucket, objectName=src, value="small" );
				var trg = CustomS3::key( ctx, "small-copy.txt" );
				s3Copy( srcBucketName=ctx.bucket, srcObjectName=src, trgBucketName=ctx.bucket, trgObjectName=trg );
				expect( s3Read( bucketName=ctx.bucket, objectName=trg ) ).toBe( "small" );
				expect( etagOf( s3GetMetaData( bucketName=ctx.bucket, objectName=trg ) ) ).notToInclude( "-" );
			});

			it( title="s3Move of a large object", body=function() {
				var src = CustomS3::key( ctx, "move.bin" );
				var data = bigBinary( 7 * MIB );
				s3Write( bucketName=ctx.bucket, objectName=src, value=data );
				var trg = CustomS3::key( ctx, "moved.bin" );
				s3Move( srcBucketName=ctx.bucket, srcObjectName=src, trgBucketName=ctx.bucket, trgObjectName=trg );
				expect( s3Exists( bucketName=ctx.bucket, objectName=src ) ).toBeFalse();
				expect( hash( s3ReadBinary( bucketName=ctx.bucket, objectName=trg ), "SHA-256" ) ).toBe( hash( data, "SHA-256" ) );
			});

			it( title="a failing part aborts the upload", body=function() {
				var src = CustomS3::key( ctx, "fail.bin" );
				s3Write( bucketName=ctx.bucket, objectName=src, value=bigBinary( 12 * MIB ) );
				var trg = CustomS3::key( ctx, "fail-copy.bin" );
				setProp( "lucee.s3.test.multipartCopyFailPart", 2 );
				expect( function() {
					s3Copy( srcBucketName=ctx.bucket, srcObjectName=src, trgBucketName=ctx.bucket, trgObjectName=trg );
				}).toThrow( regex="part \[2\]" );
				expect( s3Exists( bucketName=ctx.bucket, objectName=trg ) ).toBeFalse();
				// no incomplete multipart upload is left for the target
				var rsp = CustomS3::signedRequest( ctx, "GET", "/" & ctx.bucket, "uploads=" );
				expect( left( rsp.status_code, 1 ) ).toBe( "2", rsp.fileContent );
				expect( rsp.fileContent ).notToInclude( "<Key>" & trg & "</Key>" );
			});
		});
	}

	private string function etagOf( required struct md ) {
		var e = md.headers.ETag ?: ( md.eTag ?: "" );
		return replace( e, '"', "", "all" );
	}

	/** a binary of the given size that is not the same in every part */
	private binary function bigBinary( required numeric size ) {
		var chunk = "";
		loop from=1 to=1024 index="local.i" {
			chunk &= numberFormat( i, "0000" ) & "-";
		}
		var str = repeatString( chunk, ceiling( arguments.size / len( chunk ) ) );
		return charsetDecode( left( str, arguments.size ), "utf-8" );
	}

	private void function setProp( required string name, any value ) {
		if ( isNull( arguments.value ) ) System::clearProperty( arguments.name );
		else System::setProperty( arguments.name, toString( arguments.value ) );
	}
}
