/**
 * LDEV-7161: large uploads, downloads and copies with the SDK v2 S3 Transfer Manager (parallel multipart above
 * lucee.s3.transferThreshold, default 16 MiB, part size lucee.s3.transferPartSize, default 8 MiB).
 * https://luceeserver.atlassian.net/browse/LDEV-7161
 *
 * Runs against the S3 compatible server from the S3_CUSTOM_* environment variables (MinIO in the CI). The transfer
 * manager settings are system properties, so they cannot differ per provider inside one JVM.
 */
import java.lang.System;

component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	variables.MIB = 1024 * 1024;

	function run( testResults, testBox ) {
		describe( title="LDEV-7161: S3 Transfer Manager", skip=!CustomS3::isSupported(), body=function() {

			it( title="a 20 MiB file is uploaded with s3Upload and read back unchanged", body=function() {
				withSettings( {}, function() {
					var ctx = CustomS3::prepare( "7161a" );
					try {
						var src = bigFile( 20 * variables.MIB );
						var obj = CustomS3::key( ctx, "upload.bin" );
						s3Upload( bucketName=ctx.bucket, objectName=obj, source=src );
						checkSame( ctx, obj, src );
					}
					finally {
						CustomS3::cleanup( ctx );
					}
				} );
			} );

			it( title="a 20 MiB file is copied to s3:// with fileCopy and back to a local file", body=function() {
				withSettings( {}, function() {
					var ctx = CustomS3::prepare( "7161b" );
					try {
						var src = bigFile( 20 * variables.MIB );
						var obj = CustomS3::key( ctx, "vfs.bin" );
						fileCopy( src, "s3://" & ctx.bucket & "/" & obj );
						var dst = expandPath( "{temp-directory}/ldev7161-back-" & createUUID() & ".bin" );
						fileCopy( "s3://" & ctx.bucket & "/" & obj, dst );
						expect( hashFile( dst ) ).toBe( hashFile( src ) );
						fileDelete( dst );
					}
					finally {
						CustomS3::cleanup( ctx );
					}
				} );
			} );

			it( title="a large binary and a large string written with s3Write and fileWrite", body=function() {
				withSettings( {}, function() {
					var ctx = CustomS3::prepare( "7161c" );
					try {
						var data = fileReadBinary( bigFile( 18 * variables.MIB ) );
						var obj = CustomS3::key( ctx, "binary.bin" );
						s3Write( bucketName=ctx.bucket, objectName=obj, value=data );
						expect( hash( s3ReadBinary( bucketName=ctx.bucket, objectName=obj ) ) ).toBe( hash( data ) );

						var text = repeatString( "0123456789abcdef", 17 * variables.MIB / 8 );
						var obj2 = CustomS3::key( ctx, "string.txt" );
						fileWrite( "s3://" & ctx.bucket & "/" & obj2, text );
						expect( len( fileRead( "s3://" & ctx.bucket & "/" & obj2 ) ) ).toBe( len( text ) );
						expect( hash( fileRead( "s3://" & ctx.bucket & "/" & obj2 ) ) ).toBe( hash( text ) );
					}
					finally {
						CustomS3::cleanup( ctx );
					}
				} );
			} );

			it( title="s3Download of a large object to a local file", body=function() {
				withSettings( {}, function() {
					var ctx = CustomS3::prepare( "7161d" );
					try {
						var src = bigFile( 20 * variables.MIB );
						var obj = CustomS3::key( ctx, "download.bin" );
						s3Upload( bucketName=ctx.bucket, objectName=obj, source=src );
						var dst = expandPath( "{temp-directory}/ldev7161-dl-" & createUUID() & ".bin" );
						s3Download( bucketName=ctx.bucket, objectName=obj, target=dst );
						expect( hashFile( dst ) ).toBe( hashFile( src ) );
						fileDelete( dst );
					}
					finally {
						CustomS3::cleanup( ctx );
					}
				} );
			} );

			it( title="content type, user metadata and storage settings survive a transfer manager upload", body=function() {
				withSettings( {}, function() {
					var ctx = CustomS3::prepare( "7161e" );
					try {
						var src = bigFile( 20 * variables.MIB );
						var obj = CustomS3::key( ctx, "meta.bin" );
						s3Upload( bucketName=ctx.bucket, objectName=obj, source=src, headers={ "Content-Type": "application/x-ldev7161" }, metadata={ "origin": "ldev7161" } );
						var md = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, acl=false );
						expect( md.headers[ "Content-Type" ] ?: "" ).toBe( "application/x-ldev7161" );
						expect( md.metadata.origin ?: "" ).toBe( "ldev7161" );
					}
					finally {
						CustomS3::cleanup( ctx );
					}
				} );
			} );

			it( title="the same results with the transfer manager switched off", body=function() {
				withSettings( { "lucee.s3.transferManager": "false" }, function() {
					var ctx = CustomS3::prepare( "7161f" );
					try {
						var src = bigFile( 20 * variables.MIB );
						var obj = CustomS3::key( ctx, "off.bin" );
						s3Upload( bucketName=ctx.bucket, objectName=obj, source=src );
						checkSame( ctx, obj, src );
					}
					finally {
						CustomS3::cleanup( ctx );
					}
				} );
			} );

			it( title="a custom threshold and part size, and small objects below the threshold", body=function() {
				withSettings( { "lucee.s3.transferThreshold": "6MiB", "lucee.s3.transferPartSize": "5MiB" }, function() {
					var ctx = CustomS3::prepare( "7161g" );
					try {
						var src = bigFile( 13 * variables.MIB );
						var obj = CustomS3::key( ctx, "custom.bin" );
						s3Upload( bucketName=ctx.bucket, objectName=obj, source=src );
						checkSame( ctx, obj, src );

						var small = "small object";
						var sobj = CustomS3::key( ctx, "small.txt" );
						s3Write( bucketName=ctx.bucket, objectName=sobj, value=small );
						expect( s3Read( bucketName=ctx.bucket, objectName=sobj ) ).toBe( small );
					}
					finally {
						CustomS3::cleanup( ctx );
					}
				} );
			} );

			it( title="s3Copy and s3Move of a large object", body=function() {
				withSettings( {}, function() {
					var ctx = CustomS3::prepare( "7161h" );
					try {
						var src = bigFile( 20 * variables.MIB );
						var obj = CustomS3::key( ctx, "copy-src.bin" );
						s3Upload( bucketName=ctx.bucket, objectName=obj, source=src );
						s3Copy( srcBucketName=ctx.bucket, srcObjectName=obj, trgBucketName=ctx.bucket, trgObjectName=CustomS3::key( ctx, "copy-dst.bin" ) );
						checkSame( ctx, CustomS3::key( ctx, "copy-dst.bin" ), src );
						s3Move( srcBucketName=ctx.bucket, srcObjectName=obj, trgBucketName=ctx.bucket, trgObjectName=CustomS3::key( ctx, "move-dst.bin" ) );
						checkSame( ctx, CustomS3::key( ctx, "move-dst.bin" ), src );
						expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();
					}
					finally {
						CustomS3::cleanup( ctx );
					}
				} );
			} );
		} );
	}

	private function checkSame( required struct ctx, required string obj, required string src ) {
		var dst = expandPath( "{temp-directory}/ldev7161-check-" & createUUID() & ".bin" );
		s3Download( bucketName=ctx.bucket, objectName=obj, target=dst );
		expect( getFileInfo( dst ).size ).toBe( getFileInfo( src ).size );
		expect( hashFile( dst ) ).toBe( hashFile( src ) );
		fileDelete( dst );
	}

	/** a local file with random binary content of the given size */
	private string function bigFile( required numeric size ) {
		var f = expandPath( "{temp-directory}/ldev7161-" & arguments.size & ".bin" );
		if ( !fileExists( f ) || getFileInfo( f ).size != arguments.size ) {
			var out = new java:java.io.FileOutputStream( f );
			try {
				fillRandom( out, arguments.size );
			}
			finally {
				out.close();
			}
		}
		return f;
	}

	private void function fillRandom( required any out, required numeric size ) {
		var rnd = new java:java.util.Random( 7161 );
		var remaining = arguments.size;
		var chunk = 1 * variables.MIB;
		while ( remaining > 0 ) {
			var n = min( chunk, remaining );
			var bytes = charsetDecode( repeatString( "x", n ), "utf-8" );
			rnd.nextBytes( bytes );
			arguments.out.write( bytes );
			remaining -= n;
		}
	}

	private string function hashFile( required string f ) {
		return lcase( hash( fileReadBinary( f ), "md5" ) );
	}

	/** runs the callback with the given system properties and restores the previous values */
	private function withSettings( required struct settings, required function callback ) {
		var old = applySettings( arguments.settings );
		try {
			arguments.callback();
		}
		finally {
			restoreSettings( old );
		}
	}

	/** sets the system properties, returns the previous values ("" for a property that was not set) */
	private struct function applySettings( required struct settings ) {
		var old = {};
		var names = structKeyArray( arguments.settings );
		for ( var i = 1; i <= arrayLen( names ); i++ ) {
			var name = names[ i ];
			old[ name ] = System::getProperty( name ) ?: "";
			System::setProperty( name, arguments.settings[ name ] );
		}
		return old;
	}

	private void function restoreSettings( required struct old ) {
		var names = structKeyArray( arguments.old );
		for ( var i = 1; i <= arrayLen( names ); i++ ) {
			var name = names[ i ];
			if ( len( arguments.old[ name ] ) ) System::setProperty( name, arguments.old[ name ] );
			else System::clearProperty( name );
		}
	}
}
