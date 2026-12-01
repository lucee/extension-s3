/**
 * LDEV-7042: when no accessKeyId/secretAccessKey is set, use the AWS default credentials provider chain
 * (EC2 instance role, ECS task role, env vars, system properties, ~/.aws profile).
 * https://luceeserver.atlassian.net/browse/LDEV-7042
 *
 * Works on AmazonS3Client directly (loaded by the class loader of the s3 resource provider).
 * No S3 server is required: client creation must not throw, and a request with no chain credentials
 * must fail with a clear error rather than the old "Could not found accessKeyId" exception.
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {

		describe( title="LDEV-7042: default credentials provider chain", body=function() {

			it( title="AmazonS3Client.get() with no credentials does not throw at client creation", body=function() {
				var s3Client = getClient( "", "http://127.0.0.1:1", 600000, { socketTimeout: 1000, connectionTimeout: 500 } );
				expect( isNull( s3Client ) ).toBeFalse();
				expect( isNull( innerClient( s3Client ) ) ).toBeFalse();
			});

			it( title="a request with no Lucee credentials fails with a credentials or connection error, not the old missing-key exception", body=function() {
				var s3Client = getClient( "", "http://127.0.0.1:1", 600000, { socketTimeout: 1000, connectionTimeout: 500 } );
				var msg = "";
				try {
					s3Client.listBuckets();
				}
				catch ( any e ) {
					msg = fullMessage( e );
				}
				expect( len( trim( msg ) ) ).toBeGT( 0, "listBuckets() should fail when talking to a closed local port with no (or unusable) credentials" );
				expect( msg ).notToInclude( "Could not found accessKeyId" );
				expect( msg ).notToInclude( "Could not found an accessKeyId" );
				expect( msg ).notToInclude( "missing S3 credentials" );
			});

			it( title="explicit credentials still create a client (unchanged path)", body=function() {
				var s3Client = getClient( "ldev7042-key", "http://127.0.0.1:1", 600000, { socketTimeout: 1000, connectionTimeout: 500 }, "ldev7042-secret" );
				expect( isNull( s3Client ) ).toBeFalse();
				expect( isNull( innerClient( s3Client ) ) ).toBeFalse();
			});

		});
	}

	/** the class loader of the s3 resource provider, it loads the classes of the extension */
	private function providerClassLoader() {
		loop array=getPageContext().getConfig().getResourceProviders() item="local.provider" {
			if ( provider.getScheme() == "s3" ) return provider.getClass().getClassLoader();
		}
		throw "the resource provider for s3 is not available";
	}

	private function clientClass() {
		return providerClassLoader().loadClass( "org.lucee.extension.resource.s3.AmazonS3Client" );
	}

	/**
	 * AmazonS3Client.get() with the given pool settings (loaded like the application settings do).
	 * 2.0 get() takes a primitive boolean pathStyleAccess and has no ssl argument (unlike 2.1 / master).
	 */
	private function getClient( required string key, required string host, required numeric liveTimeout, required struct pool, string secret = "secret" ) {
		var cl = providerClassLoader();
		var propsClass = cl.loadClass( "org.lucee.extension.resource.s3.S3Properties" );
		var types = javaCast( "java.lang.Class[]", [ cl.loadClass( "lucee.runtime.PageContext" ), cl.loadClass( "lucee.runtime.type.Struct" ), cl.loadClass( "java.lang.String" ) ] );
		var props = propsClass.getMethod( "load", types ).invoke( javaCast( "null", "" ), javaCast( "java.lang.Object[]", [ getPageContext(), { s3: { accessKeyId: "a", awsSecretKey: "b", pool: arguments.pool } }, "" ] ) );
		var httpPool = props.getHttpPool();

		var regionClass = cl.loadClass( "org.lucee.extension.resource.s3.region.RegionFactory$Region" );
		var region = cl.loadClass( "org.lucee.extension.resource.s3.region.RegionFactory" ).getField( "US_EAST_1" ).get( javaCast( "null", "" ) );
		var logClass = cl.loadClass( "lucee.commons.io.log.Log" );
		var strClass = cl.loadClass( "java.lang.String" );
		var get = clientClass().getMethod( "get", javaCast( "java.lang.Class[]", [ strClass, strClass, strClass, regionClass,
			createObject( "java", "java.lang.Long" ).TYPE, createObject( "java", "java.lang.Boolean" ).TYPE, httpPool.getClass(), logClass ] ) );
		return get.invoke( javaCast( "null", "" ), javaCast( "java.lang.Object[]", [ arguments.key, arguments.secret, arguments.host, region,
			javaCast( "long", arguments.liveTimeout ), javaCast( "boolean", true ), httpPool, getPageContext().getConfig().getLog( "application" ) ] ) );
	}

	/** the inner com.amazonaws.services.s3.AmazonS3 of the wrapper */
	private function innerClient( required wrapper ) {
		var f = clientClass().getDeclaredField( "client" );
		f.setAccessible( true );
		return f.get( arguments.wrapper );
	}

	/** message, detail and stack trace (with the "Caused by" of the Java exception) of a catch block */
	private string function fullMessage( required e ) {
		return ( e.message ?: "" ) & " " & ( e.detail ?: "" ) & " " & ( e.stacktrace ?: "" );
	}
}
