/**
 * LDEV-7162: when no accessKeyId/secretAccessKey is configured, the extension signs with the SDK v2
 * DefaultCredentialsProvider (environment variables, system properties, web identity, profile/SSO, container
 * and pod identity, EC2 instance role). Explicit keys always win.
 * https://luceeserver.atlassian.net/browse/LDEV-7162
 *
 * Runs against Amazon S3 with the S3_ACCESS_KEY_ID / S3_SECRET_KEY test credentials, passed to the chain through
 * the Java system properties aws.accessKeyId / aws.secretAccessKey (the environment of the test JVM cannot be
 * changed). Roles of EC2, ECS and EKS cannot be tested here.
 */
import java.lang.System;

component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {
		describe( title="LDEV-7162: default credential chain", skip=Util::isAWSNotSupported() || len( server.system.environment.AWS_ACCESS_KEY_ID ?: "" ) > 0, body=function() {

			it( title="without keys, s3ListBuckets, s3Write, s3Read and fileWrite(s3://) use the chain", body=function() {
				withChainCredentials( function() {
					var cred = Util::getAWSCredentials();
					var bucket = Util::createBucketName( "7162a" );
					try {
						s3CreateBucket( bucketName=bucket, accessKeyId=cred.ACCESS_KEY_ID, secretAccessKey=cred.SECRET_KEY );
						var buckets = s3ListBuckets();
						expect( buckets.recordCount ).toBeGT( 0 );

						s3Write( bucketName=bucket, objectName="chain/write.txt", value="written with the chain" );
						expect( s3Read( bucketName=bucket, objectName="chain/write.txt" ) ).toBe( "written with the chain" );

						fileWrite( "s3:///" & bucket & "/chain/vfs.txt", "vfs with the chain" );
						expect( s3Read( bucketName=bucket, objectName="chain/vfs.txt" ) ).toBe( "vfs with the chain" );
					}
					finally {
						try { s3DeleteBucket( bucketName=bucket, force=true, accessKeyId=cred.ACCESS_KEY_ID, secretAccessKey=cred.SECRET_KEY ); } catch ( any e ) {}
					}
				} );
			} );

			it( title="explicit keys win over the chain", body=function() {
				withChainCredentials( function() {
					var cred = Util::getAWSCredentials();
					var bucket = Util::createBucketName( "7162b" );
					try {
						s3CreateBucket( bucketName=bucket, accessKeyId=cred.ACCESS_KEY_ID, secretAccessKey=cred.SECRET_KEY );
						s3Write( bucketName=bucket, objectName="chain/a.txt", value="a" );
						var failed = false;
						try {
							s3Read( bucketName=bucket, objectName="chain/a.txt", accessKeyId="AKIAINVALID7162XXXXX", secretAccessKey="invalidsecretinvalidsecretinvalidsecret12" );
						}
						catch ( any e ) {
							failed = true;
						}
						expect( failed ).toBeTrue();
					}
					finally {
						try { s3DeleteBucket( bucketName=bucket, force=true, accessKeyId=cred.ACCESS_KEY_ID, secretAccessKey=cred.SECRET_KEY ); } catch ( any e ) {}
					}
				} );
			} );

			it( title="presigned GET and PUT URLs created without keys are signed with the chain", body=function() {
				withChainCredentials( function() {
					var cred = Util::getAWSCredentials();
					var bucket = Util::createBucketName( "7162c" );
					try {
						s3CreateBucket( bucketName=bucket, accessKeyId=cred.ACCESS_KEY_ID, secretAccessKey=cred.SECRET_KEY );
						var putUrl = s3GeneratePresignedURL( bucketNameOrPath=bucket, objectName="chain/put.txt", httpMethod="PUT" );
						http method="PUT" url=putUrl result="local.rsp" timeout=30 { httpparam type="body" value="uploaded"; }
						expect( rsp.status_code ).toBe( 200 );

						var getUrl = s3GeneratePresignedURL( bucketNameOrPath=bucket, objectName="chain/put.txt" );
						http method="GET" url=getUrl result="local.rsp2" timeout=30;
						expect( rsp2.status_code ).toBe( 200 );
						expect( toString( rsp2.fileContent ) ).toBe( "uploaded" );
					}
					finally {
						try { s3DeleteBucket( bucketName=bucket, force=true, accessKeyId=cred.ACCESS_KEY_ID, secretAccessKey=cred.SECRET_KEY ); } catch ( any e ) {}
					}
				} );
			} );
		} );
	}

	/** sets the chain credentials as system properties for the callback and restores the previous values */
	private function withChainCredentials( required function callback ) {
		// earlier tests may have set the custom S3 server (MinIO) in the application settings, clear them so the
		// calls without keys go to Amazon S3 and use the default credential chain
		application action="update" s3={};
		var cred = Util::getAWSCredentials();
		var oldId = System::getProperty( "aws.accessKeyId" );
		var oldSecret = System::getProperty( "aws.secretAccessKey" );
		System::setProperty( "aws.accessKeyId", cred.ACCESS_KEY_ID );
		System::setProperty( "aws.secretAccessKey", cred.SECRET_KEY );
		try {
			callback();
		}
		finally {
			if ( isNull( oldId ) ) System::clearProperty( "aws.accessKeyId" ); else System::setProperty( "aws.accessKeyId", oldId );
			if ( isNull( oldSecret ) ) System::clearProperty( "aws.secretAccessKey" ); else System::setProperty( "aws.secretAccessKey", oldSecret );
		}
	}
}
