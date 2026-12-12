<cfscript>
	// calls s3GeneratePostPolicy with the arguments of url.args (JSON) and returns the result as JSON, errors as "error"
	result = {};
	try {
		a = deserializeJSON( url.args );
		// expireDate only when given (a null can not be passed to a datetime argument)
		if ( structKeyExists( a, "expireSeconds" ) ) {
			res = s3GeneratePostPolicy( bucketNameOrPath = a.bucket, objectName = a.objectName ?: "", keyPrefix = a.keyPrefix ?: "",
				expireDate = dateAdd( "s", a.expireSeconds, now() ), conditions = a.conditions ?: {} );
		}
		else {
			res = s3GeneratePostPolicy( bucketNameOrPath = a.bucket, objectName = a.objectName ?: "", keyPrefix = a.keyPrefix ?: "",
				conditions = a.conditions ?: {} );
		}
		result.value = {
			url: res.url,
			fields: res.fields,
			fieldNames: structKeyArray( res.fields ),
			expiration: dateTimeFormat( dateConvert( "local2Utc", res.expiration ), "yyyy-mm-dd'T'HH:nn:ss" )
		};
	}
	catch ( any e ) {
		result.error = e.message;
	}
	content type="application/json" reset=true;
	writeOutput( serializeJSON( result ) );
	abort;
</cfscript>
