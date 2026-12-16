/**
 * LDEV-6864: an invalid pool setting became 0 (wait forever for a connection or an answer, or no connection at all)
 * instead of being ignored.
 * https://luceeserver.atlassian.net/browse/LDEV-6864
 *
 * Loads the settings with S3Properties.load, no S3 server needed.
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {

		describe( title="LDEV-6864: invalid pool settings", body=function() {

			it( title="invalid connectionTimeout keeps the default", body=function() {
				var config = clientConfig( { accessKeyId: "a", awsSecretKey: "b", pool: { connectionTimeout: "nope" } } );
				expect( config.getConnectionTimeout() ).toBe( 10000 );
			});

			it( title="invalid connectionTimeout keeps the default on the built HTTP client", body=function() {
				var built = builtClientValues( { accessKeyId: "a", awsSecretKey: "b", pool: { connectionTimeout: "nope" } } );
				expect( built.connectionTimeout ).toBe( 10000, "connectionTimeout of the built HTTP client" );
				expect( built.connectionAcquisitionTimeout ).toBe( 10000, "connectionAcquisitionTimeout of the built HTTP client" );
			});

			it( title="invalid socketTimeout keeps the default", body=function() {
				var config = clientConfig( { accessKeyId: "a", awsSecretKey: "b", pool: { socketTimeout: "nope" } } );
				expect( config.getSocketTimeout() ).toBe( 50000 );
			});

			it( title="invalid socketTimeout keeps the default on the built HTTP client", body=function() {
				expect( builtClientValues( { accessKeyId: "a", awsSecretKey: "b", pool: { socketTimeout: "nope" } } ).socketTimeout ).toBe( 50000, "socketTimeout of the built HTTP client" );
			});

			it( title="invalid maxConnections keeps the default", body=function() {
				var config = clientConfig( { accessKeyId: "a", awsSecretKey: "b", pool: { maxConnections: "nope" } } );
				expect( config.getMaxConnections() ).toBe( 128 );
			});

			it( title="invalid maxConnections keeps the default on the built HTTP client", body=function() {
				expect( builtClientValues( { accessKeyId: "a", awsSecretKey: "b", pool: { maxConnections: "nope" } } ).maxConnections ).toBe( 128, "maxConnections of the built HTTP client" );
			});

			it( title="valid values next to an invalid one are used", body=function() {
				var config = clientConfig( { accessKeyId: "a", awsSecretKey: "b", pool: { maxConnections: "nope", socketTimeout: 1500 } } );
				expect( config.getMaxConnections() ).toBe( 128 );
				expect( config.getSocketTimeout() ).toBe( 1500 );
			});

			it( title="valid values next to an invalid one are used by the built HTTP client", body=function() {
				var built = builtClientValues( { accessKeyId: "a", awsSecretKey: "b", pool: { maxConnections: "nope", socketTimeout: 1500 } } );
				expect( built.maxConnections ).toBe( 128, "maxConnections of the built HTTP client" );
				expect( built.socketTimeout ).toBe( 1500, "socketTimeout of the built HTTP client" );
			});

			it( title="valid values are still used", body=function() {
				var config = clientConfig( { accessKeyId: "a", awsSecretKey: "b", pool: { maxConnections: "9", connectionTimeout: 1234, socketTimeout: "1500" } } );
				expect( config.getMaxConnections() ).toBe( 9 );
				expect( config.getConnectionTimeout() ).toBe( 1234 );
				expect( config.getSocketTimeout() ).toBe( 1500 );
			});

			it( title="valid values are still used by the built HTTP client", body=function() {
				var built = builtClientValues( { accessKeyId: "a", awsSecretKey: "b", pool: { maxConnections: "9", connectionTimeout: 1234, socketTimeout: "1500" } } );
				expect( built.maxConnections ).toBe( 9, "maxConnections of the built HTTP client" );
				expect( built.connectionTimeout ).toBe( 1234, "connectionTimeout of the built HTTP client" );
				expect( built.socketTimeout ).toBe( 1500, "socketTimeout of the built HTTP client" );
			});

		});
	}

	/**
	 * loads the s3 settings like the extension does for an application, the pool settings are in the returned
	 * S3HttpPoolSettings (SDK v2 has no com.amazonaws.ClientConfiguration anymore), the classes of the extension
	 * are loaded by the class loader of its resource provider
	 */
	private function clientConfig( required struct settings ) {
		var cl = "";
		loop array=getPageContext().getConfig().getResourceProviders() item="local.provider" {
			if ( provider.getScheme() == "s3" ) {
				cl = provider.getClass().getClassLoader();
				break;
			}
		}
		expect( isSimpleValue( cl ) ).toBeFalse( "the resource provider for s3 is not available" );
		var cls = cl.loadClass( "org.lucee.extension.resource.s3.S3Properties" );
		var types = javaCast( "java.lang.Class[]", [ cl.loadClass( "lucee.runtime.PageContext" ), cl.loadClass( "lucee.runtime.type.Struct" ), cl.loadClass( "java.lang.String" ) ] );
		var props = cls.getMethod( "load", types ).invoke( javaCast( "null", "" ), javaCast( "java.lang.Object[]", [ getPageContext(), { s3: arguments.settings }, "" ] ) );
		var pool = props.getHttpPool();
		// the values the HTTP client is built with, a setting that is not set keeps the default of 2.x
			return {
			getMaxConnections: function() { return pool.getEffectiveMaxConnections(); },
			getConnectionTimeout: function() { return pool.getEffectiveConnectionTimeout(); },
			getSocketTimeout: function() { return pool.getEffectiveSocketTimeout(); },
			getConnectionMaxIdleMillis: function() { return pool.getEffectiveConnectionMaxIdleMillis(); }
			};
	}

	/**
	 * builds an S3 client with the given pool settings (as the application settings do) and reads the values of its
	 * ApacheHttpClient by reflection: maxConnections from the connection pool, the timeouts from the request config and
	 * connectionMaxIdleMillis from the options of the client
	 */
	private function builtClientValues( required struct settings ) {
		var cl = providerClassLoader();
		var strClass = cl.loadClass( "java.lang.String" );
		var propsClass = cl.loadClass( "org.lucee.extension.resource.s3.S3Properties" );
		var types = javaCast( "java.lang.Class[]", [ cl.loadClass( "lucee.runtime.PageContext" ), cl.loadClass( "lucee.runtime.type.Struct" ), strClass ] );
		var props = propsClass.getMethod( "load", types ).invoke( javaCast( "null", "" ), javaCast( "java.lang.Object[]", [ getPageContext(), { s3: arguments.settings }, "" ] ) );
		var httpPool = props.getHttpPool();
		var regionClass = cl.loadClass( "org.lucee.extension.resource.s3.region.RegionFactory$Region" );
		var region = cl.loadClass( "org.lucee.extension.resource.s3.region.RegionFactory" ).getField( "US_EAST_1" ).get( javaCast( "null", "" ) );
		var boolObj = cl.loadClass( "java.lang.Boolean" );
		var clientClass = cl.loadClass( "org.lucee.extension.resource.s3.AmazonS3Client" );
		var get = clientClass.getMethod( "get", javaCast( "java.lang.Class[]", [ strClass, strClass, strClass, regionClass,
			createObject( "java", "java.lang.Long" ).TYPE, boolObj, boolObj, httpPool.getClass(), cl.loadClass( "lucee.commons.io.log.Log" ) ] ) );
		var key = "pooltest-" & createUUID();
		var wrapper = get.invoke( javaCast( "null", "" ), javaCast( "java.lang.Object[]", [ key, "secret", "http://127.0.0.1:1", region,
			javaCast( "long", 600000 ), createObject( "java", "java.lang.Boolean" ).TRUE, createObject( "java", "java.lang.Boolean" ).FALSE, httpPool, getPageContext().getConfig().getLog( "application" ) ] ) );
		try {
			var http = fieldValue( fieldValue( wrapper, "client" ), "http" );
			var requestConfig = fieldValue( http, "requestConfig" );
			var cm = fieldValue( http, "httpClient" ).getHttpClientConnectionManager();
			var idleKey = cl.loadClass( "software.amazon.awssdk.http.SdkHttpConfigurationOption" ).getField( "CONNECTION_MAX_IDLE_TIMEOUT" ).get( javaCast( "null", "" ) );
			var idle = fieldValue( http, "resolvedOptions" ).get( idleKey );
			var values = {
				maxConnections: cm.getMaxTotal(),
				connectionTimeout: requestConfig.connectionTimeout().toMillis(),
				connectionAcquisitionTimeout: requestConfig.connectionAcquireTimeout().toMillis(),
				socketTimeout: requestConfig.socketTimeout().toMillis(),
				connectionMaxIdleMillis: idle.toMillis()
			};
		}
		catch ( any e ) {
			releaseTestClient( cl, wrapper );
			rethrow;
		}
		releaseTestClient( cl, wrapper );
		return values;
	}

	/** shuts down a client created by builtClientValues() and removes it from the static pool */
	private function releaseTestClient( required cl, required wrapper ) {
		arguments.wrapper.shutdown();
		var poolField = arguments.cl.loadClass( "org.lucee.extension.resource.s3.AmazonS3Client" ).getDeclaredField( "pool" );
		poolField.setAccessible( true );
		var it = poolField.get( javaCast( "null", "" ) ).values().iterator();
		while ( it.hasNext() ) {
			if ( it.next().equals( arguments.wrapper ) ) it.remove();
		}
	}

	private function providerClassLoader() {
		loop array=getPageContext().getConfig().getResourceProviders() item="local.provider" {
			if ( provider.getScheme() == "s3" ) return provider.getClass().getClassLoader();
		}
		throw "the resource provider for s3 is not available";
	}

	private function fieldValue( required obj, required string name ) {
		var clazz = arguments.obj.getClass();
		while ( !isNull( clazz ) ) {
			try {
				var f = clazz.getDeclaredField( arguments.name );
				f.setAccessible( true );
				return f.get( arguments.obj );
			}
			catch ( java.lang.NoSuchFieldException e ) {
				clazz = clazz.getSuperclass();
			}
		}
		throw "no field [#arguments.name#] in [#arguments.obj.getClass().getName()#]";
	}
}

