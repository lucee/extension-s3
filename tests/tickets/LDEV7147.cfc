/**
 * LDEV-7147: a bucket name prefix/suffix mapping without a region (setting bucketMappingMissingRegion: ignore, warn,
 * error), s3ResolveBucket() and the new options of s3GenerateURI() (location, encode, custom host).
 * https://luceeserver.atlassian.net/browse/LDEV-7147
 *
 * No S3 server is needed: the scenarios run in the application of LDEV7147/Application.cfc with a host that does
 * not answer and credentials that do not exist, so every spec also shows that no request is sent.
 */
import java.lang.System;
import java.net.URI;

component extends="org.lucee.cfml.test.LuceeTestCase" labels="s3" {

	variables.SFX = { suffixes: { "eu-central-1": "-dr" } };
	variables.MSG = "no region resolved for bucket";

	function run( testResults, testBox ) {

		describe( title="LDEV-7147: bucketMappingMissingRegion", body=function() {

			it( title="default (warn): the unmapped name is used, the call continues", body=function() {
				var bucket = uniqueBucket( "warn" );
				var res = call( SFX, "resolve", { bucket: bucket } );
				expect( res.remoteBucket ).toBe( bucket );
				expect( res.regionMissing ).toBeTrue();
				expect( res.mapped ).toBeFalse();
				expect( res.region ).toBe( "" );
				// the warning is logged once per bucket (only checked when the log file can be found)
				call( SFX, "resolve", { bucket: bucket } );
				call( SFX, "resolve", { bucket: bucket } );
				var count = countInLogs( bucket );
				if ( count > 0 ) expect( count ).toBe( 1, "the warning must be logged once per bucket" );
			});

			it( title="ignore: the unmapped name is used", body=function() {
				var res = call( cfg( { missingRegion: "ignore" } ), "resolve", { bucket: "ldev7147" } );
				expect( res.remoteBucket ).toBe( "ldev7147" );
				expect( res.regionMissing ).toBeTrue();
			});

			it( title="error: functions and s3:// paths throw before a request is sent", body=function() {
				var c = cfg( { missingRegion: "error" } );
				expect( call( c, "resolve", { bucket: "ldev7147" }, true ).error ).toInclude( MSG );
				expect( call( c, "exists", { bucket: "ldev7147" }, true ).error ).toInclude( MSG );
				expect( call( c, "vfsRead", { path: "s3:///ldev7147/a.txt" }, true ).error ).toInclude( MSG );
				// an explicit location is a region
				var res = call( c, "resolve", { bucket: "ldev7147", location: "eu-central-1" } );
				expect( res.remoteBucket ).toBe( "ldev7147-dr" );
				expect( res.regionMissing ).toBeFalse();
			});

			it( title="a configured region without an entry in the map is silent", body=function() {
				var res = call( cfg( { missingRegion: "error", defaultLocation: "us-east-1" } ), "resolve", { bucket: "ldev7147" } );
				expect( res.remoteBucket ).toBe( "ldev7147" );
				expect( res.region ).toBe( "us-east-1" );
				expect( res.regionMissing ).toBeFalse();
				expect( res.mapped ).toBeFalse();
			});

			it( title="an excluded bucket without a region is silent", body=function() {
				var res = call( cfg( { missingRegion: "error", exclude: [ "shared-*" ] } ), "resolve", { bucket: "shared-assets" } );
				expect( res.remoteBucket ).toBe( "shared-assets" );
				expect( res.excluded ).toBeTrue();
				expect( res.regionMissing ).toBeFalse();
			});

			it( title="no mapping configured: never a message", body=function() {
				var res = call( { missingRegion: "error" }, "resolve", { bucket: "ldev7147" } );
				expect( res.mappingActive ).toBeFalse();
				expect( res.regionMissing ).toBeFalse();
				expect( call( { missingRegion: "error" }, "exists", { bucket: "ldev7147" }, true ).error ?: "" ).notToInclude( MSG );
			});

			it( title="the setting works in this.vfs.s3 and per mapping", body=function() {
				expect( call( cfg( { missingRegion: "error", vfs: true } ), "resolve", { bucket: "ldev7147" }, true ).error ).toInclude( MSG );

				// the mapping overrules the application
				var c = cfg( { missingRegion: "ignore", mapping: { key: "m7147", missingRegion: "error", suffixes: { "eu-central-1": "-dr" } } } );
				expect( call( c, "vfsRead", { path: "s3://m7147@/ldev7147/a.txt" }, true ).error ).toInclude( MSG );
				// the mapping has a region: mapped, no error (the read itself fails, nothing listens on the host)
				c = cfg( { missingRegion: "error", mapping: { key: "m7147", defaultLocation: "eu-central-1", suffixes: { "eu-central-1": "-dr" } } } );
				expect( call( c, "vfsRead", { path: "s3://m7147@/ldev7147/a.txt" }, true ).error ?: "" ).notToInclude( MSG );
			});

			it( title="the setting from the system property", body=function() {
				var name = "lucee.s3.bucketmappingmissingregion";
				var before = System::getProperty( name );
				try {
					System::setProperty( name, "error" );
					expect( call( SFX, "resolve", { bucket: "ldev7147" }, true ).error ).toInclude( MSG );
					// the application overrules the system property
					expect( call( cfg( { missingRegion: "ignore" } ), "resolve", { bucket: "ldev7147" } ).remoteBucket ).toBe( "ldev7147" );
				}
				finally {
					if ( isNull( before ) ) System::clearProperty( name );
					else System::setProperty( name, before );
				}
			});

			it( title="an invalid value lists the valid values", body=function() {
				expect( call( cfg( { missingRegion: "loud" } ), "resolve", { bucket: "ldev7147" }, true ).error ).toInclude( "ignore, warn, error" );
			});
		});

		describe( title="LDEV-7147: s3ResolveBucket", body=function() {

			it( title="no mapping", body=function() {
				var res = call( { defaultLocation: "eu-central-1" }, "resolve", { bucket: "invoices" } );
				expect( res ).toBe( { bucket: "invoices", remoteBucket: "invoices", region: "eu-central-1", prefix: "", suffix: "", mapped: false,
					excluded: false, mappingActive: false, regionMissing: false } );
			});

			it( title="suffix only", body=function() {
				var res = call( cfg( { defaultLocation: "eu-central-1" } ), "resolve", { bucket: "invoices" } );
				expect( res.remoteBucket ).toBe( "invoices-dr" );
				expect( res.suffix ).toBe( "-dr" );
				expect( res.prefix ).toBe( "" );
				expect( res.mapped ).toBeTrue();
				expect( res.mappingActive ).toBeTrue();
			});

			it( title="prefix only", body=function() {
				var res = call( { defaultLocation: "us-west-2", prefixes: { "us-west-2": "livestock-" } }, "resolve", { bucket: "susi" } );
				expect( res.remoteBucket ).toBe( "livestock-susi" );
				expect( res.prefix ).toBe( "livestock-" );
				expect( res.suffix ).toBe( "" );
			});

			it( title="prefix and suffix", body=function() {
				var res = call( { defaultLocation: "us-west-2", prefixes: { "us-west-2": "livestock-" }, suffixes: { "us-west-2": "-dr" } }, "resolve", { bucket: "susi" } );
				expect( res.remoteBucket ).toBe( "livestock-susi-dr" );
				expect( res.region ).toBe( "us-west-2" );
			});

			it( title="excluded bucket", body=function() {
				var res = call( cfg( { defaultLocation: "eu-central-1", exclude: [ "shared-assets" ] } ), "resolve", { bucket: "shared-assets" } );
				expect( res.remoteBucket ).toBe( "shared-assets" );
				expect( res.excluded ).toBeTrue();
				expect( res.mapped ).toBeFalse();
				expect( res.suffix ).toBe( "" );
			});

			it( title="explicit location", body=function() {
				var res = call( cfg( { defaultLocation: "us-east-1" } ), "resolve", { bucket: "invoices", location: "eu-central-1" } );
				expect( res.remoteBucket ).toBe( "invoices-dr" );
				expect( res.region ).toBe( "eu-central-1" );
			});

			it( title="s3:// path", body=function() {
				var res = call( cfg( { defaultLocation: "eu-central-1" } ), "resolve", { bucket: "s3:///invoices/a/b.txt" } );
				expect( res.bucket ).toBe( "invoices" );
				expect( res.remoteBucket ).toBe( "invoices-dr" );
			});
		});

		describe( title="LDEV-7147: s3GenerateURI", body=function() {

			it( title="location: no request, the mapped bucket of that region", body=function() {
				var u = call( cfg( { host: "s3.amazonaws.com" } ), "uri", { bucket: "invoices", object: "a.txt", location: "eu-central-1" } );
				expect( u ).toBe( "https://invoices-dr.s3.eu-central-1.amazonaws.com/a.txt" );
				u = call( cfg( { host: "s3.amazonaws.com" } ), "uri", { bucket: "invoices", object: "a.txt", location: "eu-central-1", type: "path" } );
				expect( u ).toBe( "https://s3.eu-central-1.amazonaws.com/invoices-dr/a.txt" );
			});

			it( title="encode: the object name round trips", body=function() {
				var key = "dir/a b##%+ü€.txt";
				var u = call( { host: "s3.amazonaws.com" }, "uri", { bucket: "my-bucket", object: key, location: "eu-west-1", encode: true } );
				expect( u ).toBe( "https://my-bucket.s3.eu-west-1.amazonaws.com/dir/a%20b%23%25%2B%C3%BC%E2%82%AC.txt" );
				var path = mid( u, len( "https://my-bucket.s3.eu-west-1.amazonaws.com/" ) + 1, len( u ) );
				expect( new URI( "https://x/" & path ).getPath() ).toBe( "/" & key );
				// without encode the name is used as is (as before)
				u = call( { host: "s3.amazonaws.com" }, "uri", { bucket: "my-bucket", object: "dir/a b.txt", location: "eu-west-1" } );
				expect( u ).toBe( "https://my-bucket.s3.eu-west-1.amazonaws.com/dir/a b.txt" );
			});

			it( title="custom host: path style without a request", body=function() {
				var u = call( {}, "uri", { bucket: "my-bucket", object: "a b.txt", encode: true } );
				expect( u ).toBe( "http://127.0.0.1:1/my-bucket/a%20b.txt" );
				expect( call( {}, "uri", { bucket: "my-bucket", object: "a.txt", type: "s3" } ) ).toBe( "s3://my-bucket/a.txt" );
				expect( call( {}, "uri", { bucket: "my-bucket", object: "a.txt", type: "arn" } ) ).toBe( "arn:aws:s3:::my-bucket/a.txt" );
			});

			it( title="the lookup fails: the configured region is used", body=function() {
				// the host does not resolve, so the region of the bucket can not be looked up
				var u = call( { host: "s3.ldev7147.invalid", defaultLocation: "eu-west-1" }, "uri", { bucket: "my-bucket", object: "a.txt", secure: false } );
				expect( u ).toBe( "http://my-bucket.s3.eu-west-1.ldev7147.invalid/a.txt" );
			});
		});
	}

	private struct function cfg( struct extra = {} ) {
		var c = duplicate( SFX );
		structAppend( c, arguments.extra );
		return c;
	}

	private string function uniqueBucket( required string name ) {
		return "ldev7147-" & arguments.name & "-" & lcase( left( createUUID(), 8 ) );
	}

	private any function call( required struct cfg, required string op, struct args = {}, boolean full = false ) {
		var u = duplicate( arguments.args );
		u.op = arguments.op;
		u.cfg = serializeJSON( arguments.cfg );
		var res = internalRequest( template: baseURI() & "index.cfm", url: u );
		expect( isJSON( res.filecontent ) ).toBe( true, "no JSON returned: " & res.filecontent );
		var data = deserializeJSON( res.filecontent );
		if ( arguments.full ) return data;
		if ( structKeyExists( data, "error" ) ) throw( message="[#arguments.op#] failed: " & data.error );
		return data.value;
	}

	/** how often the text is in the S3 log (s3.log or application.log), 0 if no log file is found */
	private numeric function countInLogs( required string text ) {
		var count = 0;
		var dirs = [];
		try { arrayAppend( dirs, expandPath( "{lucee-config}/logs" ) ); } catch ( any e ) {}
		try { arrayAppend( dirs, expandPath( "{lucee-server}/logs" ) ); } catch ( any e ) {}
		loop array=dirs item="local.dir" {
			loop list="s3.log,application.log" item="local.name" {
				var f = dir & "/" & name;
				if ( fileExists( f ) ) count += arrayLen( reMatch( reEscape( arguments.text ) & "\b", fileRead( f ) ) );
			}
		}
		return count;
	}

	private string function baseURI() {
		// the CI maps the tests of the extension to /testAdditional, locally they can be mapped to /test
		var folder = "tickets/LDEV7147/";
		if ( directoryExists( expandPath( "/testAdditional/" & folder ) ) ) return "/testAdditional/" & folder;
		return "/test/" & folder;
	}
}
