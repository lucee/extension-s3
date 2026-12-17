/**
 * LDEV-7163: conditional writes with the arguments ifNoneMatch and ifMatch of s3Write() and s3Upload().
 * https://luceeserver.atlassian.net/browse/LDEV-7163
 *
 * Runs against the S3 compatible server from the S3_CUSTOM_* environment variables (MinIO in the CI) and against
 * Amazon S3 when credentials are configured.
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {
		describe( title="LDEV-7163: conditional writes (custom S3 server)", skip=!CustomS3::isSupported(), body=function() {
			specs( "custom" );
		} );
		describe( title="LDEV-7163: conditional writes (Amazon)", skip=Util::isAWSNotSupported(), body=function() {
			specs( "aws" );
		} );
	}

	private struct function setup( required string kind ) {
		if ( arguments.kind == "custom" ) return CustomS3::prepare( "7163" );
		// drop settings (for example the custom host) that earlier tests left in the application settings
		application action="update" s3={};
		var cred = Util::getAWSCredentials();
		application action="update" s3={ accessKeyId: cred.ACCESS_KEY_ID, awsSecretKey: cred.SECRET_KEY };
		var bucket = Util::createBucketName( "7163" );
		s3CreateBucket( bucketName=bucket );
		return { bucket: bucket, prefix: "", created: true };
	}

	private void function teardown( required struct ctx ) {
		if ( structKeyExists( ctx, "cred" ) && structKeyExists( ctx.cred, "HOST" ) ) {
			CustomS3::cleanup( ctx );
		}
		else {
			try { s3DeleteBucket( bucketName=ctx.bucket, force=true ); } catch ( any e ) {}
		}
	}

	private void function specs( required string kind ) {
		var me = this;
		it( title="ifNoneMatch=true writes a new object and fails when the object exists", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "none-" & createUUID() & ".txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="first", ifNoneMatch=true );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "first" );
				var msg = failure( function() {
					s3Write( bucketName=ctx.bucket, objectName=obj, value="second", ifNoneMatch="*" );
				} );
				if ( !me.ignored( kind, msg ) ) {
					expect( msg ).toInclude( "already exists (ifNoneMatch)" );
					expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "first" );
				}
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="ifNoneMatch=false does not add a condition", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "nonefalse-" & createUUID() & ".txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="first", ifNoneMatch=false );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="second", ifNoneMatch=false );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "second" );
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="ifMatch with the current ETag writes, with an old ETag it fails", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "match-" & createUUID() & ".txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="v1" );
				var etag1 = me.etagOf( ctx, obj );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="v2", ifMatch=etag1 );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "v2" );
				var msg = failure( function() {
					s3Write( bucketName=ctx.bucket, objectName=obj, value="v3", ifMatch='"' & etag1 & '"' );
				} );
				if ( !me.ignored( kind, msg ) ) {
					expect( msg ).toInclude( "(ifMatch)" );
					expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "v2" );
				}
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="ifMatch on a missing object fails", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "missing-" & createUUID() & ".txt" );
				var msg = failure( function() {
					s3Write( bucketName=ctx.bucket, objectName=obj, value="x", ifMatch="abc" );
				} );
				if ( len( msg ) ) expect( msg ).toInclude( "(ifMatch)" );
				// Amazon S3 rejects If-Match on a missing object (404). MinIO ignores it and creates the object,
				// so on a custom server the call may succeed.
				if ( kind == "aws" ) {
					expect( msg ).toInclude( "(ifMatch)" );
					expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();
				}
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="ifNoneMatch and ifMatch together throw", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "both-" & createUUID() & ".txt" );
				var msg = failure( function() {
					s3Write( bucketName=ctx.bucket, objectName=obj, value="x", ifNoneMatch=true, ifMatch="abc" );
				} );
				expect( msg ).toInclude( "can not be used together" );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="without the new arguments an existing object is overwritten", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "plain-" & createUUID() & ".txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="a" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="b" );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "b" );
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="s3Upload with ifNoneMatch and ifMatch", body=function() {
			var ctx = me.setup( kind );
			try {
				var f = expandPath( "{temp-directory}/ldev7163-upload.txt" );
				fileWrite( f, "upload one" );
				var obj = CustomS3::key( ctx, "upload-" & createUUID() & ".txt" );
				s3Upload( bucketName=ctx.bucket, objectName=obj, source=f, ifNoneMatch=true );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "upload one" );

				fileWrite( f, "upload two" );
				var msg = failure( function() {
					s3Upload( bucketName=ctx.bucket, objectName=obj, source=f, ifNoneMatch=true );
				} );
				if ( !me.ignored( kind, msg ) ) {
					expect( msg ).toInclude( "already exists (ifNoneMatch)" );
					expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "upload one" );
				}

				var etag = me.etagOf( ctx, obj );
				s3Upload( bucketName=ctx.bucket, objectName=obj, source=f, ifMatch=etag );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "upload two" );
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="a large object (multipart upload) is written conditionally on completion", body=function() {
			var ctx = me.setup( kind );
			try {
				var f = expandPath( "{temp-directory}/ldev7163-large.bin" );
				if ( !fileExists( f ) || getFileInfo( f ).size < 110 * 1024 * 1024 )
					fileWrite( f, charsetDecode( repeatString( "a", 110 * 1024 * 1024 ), "utf-8" ) );
				var obj = CustomS3::key( ctx, "large-" & createUUID() & ".bin" );
				s3Upload( bucketName=ctx.bucket, objectName=obj, source=f, ifNoneMatch=true );
				expect( me.etagOf( ctx, obj ) ).toInclude( "-" );
				var msg = failure( function() {
					s3Upload( bucketName=ctx.bucket, objectName=obj, source=f, ifNoneMatch=true );
				} );
				if ( !me.ignored( kind, msg ) ) expect( msg ).toInclude( "already exists (ifNoneMatch)" );
			}
			finally { me.teardown( ctx ); }
		} );
	}

	/**
	 * Older S3 compatible servers (like the MinIO image of the CI) ignore If-None-Match / If-Match on writes, the write
	 * then succeeds. Amazon S3 must always reject it.
	 */
	private boolean function ignored( required string kind, required string msg ) {
		if ( arguments.kind == "custom" && !len( arguments.msg ) ) {
			systemOutput( "LDEV-7163: the custom S3 server ignores conditional writes, the failure assertion is skipped", true );
			return true;
		}
		return false;
	}

	private string function etagOf( required struct ctx, required string obj ) {
		var md = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, acl=false );
		var h = md.headers ?: {};
		for ( var k in h ) if ( compareNoCase( k, "ETag" ) == 0 ) return replace( h[ k ], '"', "", "all" );
		throw "no ETag in metadata";
	}

	private string function failure( required function fn ) {
		try {
			arguments.fn();
		}
		catch ( any e ) {
			return e.message & " " & ( e.detail ?: "" );
		}
		return "";
	}
}
