package org.lucee.extension.resource.s3.function;

import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.S3Util;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.type.Struct;
import lucee.runtime.type.dt.DateTime;
import lucee.runtime.util.Cast;

/**
 * LDEV-7142: POST policy for a browser form upload
 * 
 * s3GeneratePostPolicy( bucketNameOrPath, objectName, keyPrefix, expireDate, conditions,
 * accessKeyId, secretAccessKey, host, timeout )
 */
public class S3GeneratePostPolicy extends S3Function {

	private static final long serialVersionUID = -6406727815129331761L;

	@Override
	public Object invoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length < 1 || args.length > 9) throw eng.getExceptionUtil().createFunctionException(pc, "S3GeneratePostPolicy", 1, 9, args.length);

		String bucketNameOrPath = cast.toString(args[0]);
		String objectName = args.length > 1 && !isEmpty(args[1]) ? cast.toString(args[1]) : null;
		String keyPrefix = args.length > 2 && !isEmpty(args[2]) ? cast.toString(args[2]) : null;
		DateTime expireDate = args.length > 3 && !isEmpty(args[3]) ? cast.toDateTime(args[3], pc.getTimeZone()) : null;
		Struct conditions = args.length > 4 && !isEmpty(args[4]) ? cast.toStruct(args[4]) : null;
		String accessKeyId = args.length > 5 && args[5] != null ? cast.toString(args[5]) : null;
		String secretAccessKey = args.length > 6 && args[6] != null ? cast.toString(args[6]) : null;
		String host = args.length > 7 && args[7] != null ? cast.toString(args[7]) : null;
		double timeout = args.length > 8 && !isEmpty(args[8]) ? cast.toDoubleValue(args[8]) : 0;

		try {
			PropsAndEndpoint pae = extractFromPath(eng, bucketNameOrPath, objectName, accessKeyId, secretAccessKey, host);
			S3 s3 = S3.getInstance(pae.props != null ? pae.props : toS3Properties(pc, accessKeyId, secretAccessKey, host), toTimeout(timeout), pc.getConfig());
			return s3.generatePostPolicy(pae.bucketName, pae.objectName, keyPrefix, expireDate, conditions);
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
	}
}
