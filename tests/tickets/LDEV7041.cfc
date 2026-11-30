/**
 * LDEV-7041: first s3:// use fails when joda-time and jaxb-api are not already installed.
 * https://luceeserver.atlassian.net/browse/LDEV-7041
 *
 * org.lucee.aws-java-sdk-s3-all imports org.joda.time and javax.xml.bind by package, so the extension has to name
 * the bundles that export them in its own Require-Bundle, otherwise they are only found by a package lookup of the
 * core that can fail. Checks the manifest headers of the installed extension bundle, no S3 server needed.
 */
component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	function run( testResults, testBox ) {

		describe( title="LDEV-7041: Require-Bundle", body=function() {

			it( title="names joda-time and jaxb-api ahead of the aws sdk bundle", body=function() {
				var header = bundleHeaders().get( "Require-Bundle" ); // Dictionary, not a Map
				// blank out quoted version ranges first, they contain commas, e.g. bundle-version="[1.0,2.0)"
				var parts = listToArray( reReplace( header, '"[^"]*"', '""', "all" ), "," );
				var names = [];
				loop array=parts item="local.p" {
					arrayAppend( names, listFirst( trim( p ), ";" ) );
				}
				expect( names ).toInclude( "joda-time" );
				expect( names ).toInclude( "jaxb-api" );
				var sdk = arrayFind( names, "org.lucee.aws-java-sdk-s3-all" );
				expect( sdk ).toBeGT( 0 );
				expect( arrayFind( names, "joda-time" ) ).toBeLT( sdk );
				expect( arrayFind( names, "jaxb-api" ) ).toBeLT( sdk );
			});

		});
	}

	private function bundleHeaders() {
		// look the bundle up by symbolic name; FrameworkUtil.getBundle(provider.getClass()) can be null
		// on some Lucee lines even when the provider is registered from this extension
		var bundles = createObject( "java", "lucee.loader.engine.CFMLEngineFactory" ).getInstance().getBundleContext().getBundles();
		loop array=bundles item="local.b" {
			if ( b.getSymbolicName() == "org.lucee.s3.extension" ) return b.getHeaders();
		}
		throw "the OSGi bundle org.lucee.s3.extension is not installed";
	}

}
