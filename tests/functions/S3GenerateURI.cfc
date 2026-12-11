component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {
	function run( testResults , testBox ) {
		describe( title="Test suite for S3GenerateURI()", body=function() {
			it(title="checking function with type virtualhost",skip=isNotSupported(), body = function( currentSpec ) {
				var cred=Util::getAWSCredentials();
				var  res=S3GenerateURI(
					path:"s3:///bundle-downloadx/sentry-log4j-1.7.22.jar"
					,type:"virtualhost"
					,secured:false
					,accessKeyId:cred.ACCESS_KEY_ID
					,secretAccessKey:cred.SECRET_KEY
				);
				assertEquals("http://bundle-downloadx.s3.us-east-1.amazonaws.com/sentry-log4j-1.7.22.jar", res);
			});			
			it(title="checking function with type path",skip=isNotSupported(), body = function( currentSpec ) {
				var cred=Util::getAWSCredentials();
				var  res=S3GenerateURI(
					bucketName:"bundle-downloadx"
					,objectName:"sentry-log4j-1.7.22.jar"
					,type:"path"
					,accessKeyId:cred.ACCESS_KEY_ID
					,secretAccessKey:cred.SECRET_KEY
				);
				assertEquals("https://s3.us-east-1.amazonaws.com/bundle-downloadx/sentry-log4j-1.7.22.jar", res);
			});				
			it(title="checking function with type arn",skip=isNotSupported(), body = function( currentSpec ) {
				var cred=Util::getAWSCredentials();
				var  res=S3GenerateURI(
					bucketName:"bundle.downloadx"
					,objectName:"sentry-log4j-1.7.22.jar"
					,type:"arn"
					,accessKeyId:cred.ACCESS_KEY_ID
					,secretAccessKey:cred.SECRET_KEY
				);
				assertEquals("arn:aws:s3:::bundle.downloadx/sentry-log4j-1.7.22.jar", res);
			});					
			it(title="checking function with type arn",skip=isNotSupported(), body = function( currentSpec ) {
				var cred=Util::getAWSCredentials();
				var  res=S3GenerateURI(
					bucketName:"bundle-downloadx"
					,objectName:"sentry-log4j-1.7.22.jar"
					,type:"s3"
					,accessKeyId:cred.ACCESS_KEY_ID
					,secretAccessKey:cred.SECRET_KEY
				);
				assertEquals("s3://bundle-downloadx/sentry-log4j-1.7.22.jar", res);
			});			
		});
		// LDEV-7147: location (no request), encode and a bucket with a dot, no credentials needed
		describe( title="S3GenerateURI() without a request (location)", body=function() {
			it( title="virtualhost and path with location", body=function() {
				expect( S3GenerateURI( bucketName:"my-bucket", objectName:"a.txt", location:"eu-west-1", accessKeyId:"ldev7147", secretAccessKey:"ldev7147" ) )
					.toBe( "https://my-bucket.s3.eu-west-1.amazonaws.com/a.txt" );
				expect( S3GenerateURI( bucketName:"my-bucket", objectName:"a.txt", type:"path", secure:false, location:"eu-west-1", accessKeyId:"ldev7147", secretAccessKey:"ldev7147" ) )
					.toBe( "http://s3.eu-west-1.amazonaws.com/my-bucket/a.txt" );
			});
			it( title="encode", body=function() {
				expect( S3GenerateURI( bucketName:"my-bucket", objectName:"/a b/c+d.txt", location:"eu-west-1", encode:true, accessKeyId:"ldev7147", secretAccessKey:"ldev7147" ) )
					.toBe( "https://my-bucket.s3.eu-west-1.amazonaws.com/a%20b/c%2Bd.txt" );
			});
			it( title="a bucket with a dot: use the type path", body=function() {
				expect( S3GenerateURI( bucketName:"my.bucket", objectName:"a.txt", type:"path", location:"eu-west-1", accessKeyId:"ldev7147", secretAccessKey:"ldev7147" ) )
					.toBe( "https://s3.eu-west-1.amazonaws.com/my.bucket/a.txt" );
			});
		});
	}

	private function doFind(value){
		return value EQ "world";
	}
	
	private boolean function isNotSupported() {
		res= Util::getAWSCredentials();
		return isNull(res) || len(res)==0;
	}
}