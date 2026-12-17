/**
 * LDEV-7165: checksums in the metadata (checksum=true) and checksumAlgorithm on s3Write() and s3Upload().
 * https://luceeserver.atlassian.net/browse/LDEV-7165
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {
		describe( title="LDEV-7165: checksums (custom S3 server)", skip=!CustomS3::isSupported(), body=function() {
			specs( "custom" );
		} );
		describe( title="LDEV-7165: checksums (Amazon)", skip=Util::isAWSNotSupported(), body=function() {
			specs( "aws" );
		} );
	}

	private struct function setup( required string kind ) {
		if ( arguments.kind == "custom" ) return CustomS3::prepare( "7165" );
		// drop settings (for example the custom host) that earlier tests left in the application settings
		application action="update" s3={};
		var cred = Util::getAWSCredentials();
		application action="update" s3={ accessKeyId: cred.ACCESS_KEY_ID, awsSecretKey: cred.SECRET_KEY };
		var bucket = Util::createBucketName( "7165" );
		s3CreateBucket( bucketName=bucket );
		return { bucket: bucket, prefix: "", created: true };
	}

	private void function teardown( required struct ctx ) {
		if ( structKeyExists( ctx, "cred" ) && structKeyExists( ctx.cred, "HOST" ) ) CustomS3::cleanup( ctx );
		else {
			try { s3DeleteBucket( bucketName=ctx.bucket, force=true ); } catch ( any e ) {}
		}
	}

	/**
	 * Older S3 compatible servers (like the MinIO image of the CI) do not support the additional checksums of the SDK
	 * (they answer XAmzContentSHA256Mismatch or NotImplemented), the checksum specs are skipped there.
	 */
	private boolean function unsupported( required string kind, required struct ctx ) {
		if ( arguments.kind != "custom" ) return false;
		try {
			s3Write( bucketName=arguments.ctx.bucket, objectName=CustomS3::key( arguments.ctx, "probe-" & createUUID() & ".txt" ), value="probe", checksumAlgorithm="SHA256" );
			return false;
		}
		catch ( any e ) {
			if ( findNoCase( "XAmzContentSHA256Mismatch", e.message ) || findNoCase( "NotImplemented", e.message ) ) {
				systemOutput( "LDEV-7165: the custom S3 server does not support additional checksums, spec skipped", true );
				return true;
			}
			rethrow;
		}
	}

	private string function sha256b64( required string text ) {
		return binaryEncode( binaryDecode( lcase( hash( arguments.text, "SHA-256" ) ), "hex" ), "base64" );
	}

	private void function specs( required string kind ) {
		var me = this;
		it( title="s3Write with checksumAlgorithm SHA256 stores a SHA256 checksum", body=function() {
			var ctx = me.setup( kind );
			try {
				if ( me.unsupported( kind, ctx ) ) return;
				var obj = CustomS3::key( ctx, "sha-" & createUUID() & ".txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="checksum me", checksumAlgorithm="sha256" );
				var md = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, checksum=true );
				expect( md ).toHaveKey( "checksumAlgorithm" );
				expect( md.checksumAlgorithm ).toBe( "SHA256" );
				expect( md.checksum ).toBe( me.sha256b64( "checksum me" ) );
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="s3Upload with checksumAlgorithm CRC32C stores a CRC32C checksum", body=function() {
			var ctx = me.setup( kind );
			try {
				if ( me.unsupported( kind, ctx ) ) return;
				var f = expandPath( "{temp-directory}/ldev7165-upload.txt" );
				fileWrite( f, "crc upload" );
				var obj = CustomS3::key( ctx, "crc-" & createUUID() & ".txt" );
				s3Upload( bucketName=ctx.bucket, objectName=obj, source=f, checksumAlgorithm="CRC32C" );
				var md = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, acl=false, checksum=true );
				expect( md.checksumAlgorithm ).toBe( "CRC32C" );
				expect( len( md.checksum ) ).toBeGT( 0 );
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="s3GetMetaData without checksum has no checksum keys", body=function() {
			var ctx = me.setup( kind );
			try {
				if ( me.unsupported( kind, ctx ) ) return;
				var obj = CustomS3::key( ctx, "plain-" & createUUID() & ".txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="plain", checksumAlgorithm="SHA256" );
				var md = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj );
				expect( md ).notToHaveKey( "checksumAlgorithm" );
				expect( md ).notToHaveKey( "checksum" );
				var lean = s3GetMetaData( bucketNameOrPath=ctx.bucket, objectName=obj, acl=false, checksum=false );
				expect( lean ).notToHaveKey( "checksumAlgorithm" );
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="StoreGetMetaData with checksum=true returns the checksum", body=function() {
			var ctx = me.setup( kind );
			try {
				if ( me.unsupported( kind, ctx ) ) return;
				var obj = CustomS3::key( ctx, "store-" & createUUID() & ".txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="store checksum", checksumAlgorithm="SHA256" );
				var md = storeGetMetaData( "s3:///" & ctx.bucket & "/" & obj, true );
				expect( md.checksumAlgorithm ).toBe( "SHA256" );
				expect( md.checksum ).toBe( me.sha256b64( "store checksum" ) );
				var plain = storeGetMetaData( "s3:///" & ctx.bucket & "/" & obj );
				expect( plain ).notToHaveKey( "checksumAlgorithm" );
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="an invalid checksumAlgorithm throws a clear error", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "invalid-" & createUUID() & ".txt" );
				var msg = "";
				try {
					s3Write( bucketName=ctx.bucket, objectName=obj, value="x", checksumAlgorithm="CRC99" );
				}
				catch ( any e ) {
					msg = e.message;
				}
				expect( msg ).toInclude( "valid values are [CRC32, CRC32C, CRC64NVME, SHA1, SHA256]" );
				expect( s3Exists( bucketName=ctx.bucket, objectName=obj ) ).toBeFalse();
			}
			finally { me.teardown( ctx ); }
		} );

		it( title="writes without checksumAlgorithm behave as before", body=function() {
			var ctx = me.setup( kind );
			try {
				var obj = CustomS3::key( ctx, "default-" & createUUID() & ".txt" );
				s3Write( bucketName=ctx.bucket, objectName=obj, value="default" );
				expect( s3Read( bucketName=ctx.bucket, objectName=obj ) ).toBe( "default" );
			}
			finally { me.teardown( ctx ); }
		} );
	}
}
