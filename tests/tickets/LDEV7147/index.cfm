<cfscript>
	// executes one operation with the configuration of the Application.cfc next to this file and returns the
	// result as JSON, errors are returned as "error"
	result = {};
	try {
		hasLocation = len( url.location ?: "" ) > 0;
		switch ( url.op ) {
			case "resolve":
				if ( hasLocation ) result.value = s3ResolveBucket( bucketNameOrPath=url.bucket, location=url.location );
				else result.value = s3ResolveBucket( bucketNameOrPath=url.bucket );
			break;
			case "exists":
				result.value = s3Exists( bucketName=url.bucket, objectName="a.txt" );
			break;
			case "vfsRead":
				result.value = fileRead( url.path );
			break;
			case "uri":
				result.value = s3GenerateURI( bucketNameOrPath=url.bucket, objectName=url.object, type=url.type ?: "virtualhost",
					secure=url.secure ?: true, location=url.location ?: "", encode=url.encode ?: false );
			break;
			default:
				throw( message="unknown operation [#url.op#]" );
		}
	}
	catch ( any e ) {
		result.error = e.message;
	}
	setting showdebugoutput=false;
	content reset=true type="application/json";
	echo( serializeJSON( result ) );
</cfscript>
