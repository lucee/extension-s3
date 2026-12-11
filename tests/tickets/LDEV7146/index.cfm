<cfscript>
	// s3Exists() with the settings of the Application.cfc next to this file
	result = {};
	try {
		result.exists = s3Exists( bucketName=url.bucket, objectName=url.object );
	}
	catch ( any e ) {
		result.error = e.message;
	}
	setting showdebugoutput=false;
	content reset=true type="application/json";
	echo( serializeJSON( result ) );
</cfscript>
