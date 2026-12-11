package org.lucee.extension.resource.s3.function;

import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.S3Util;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.loader.util.Util;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.util.Cast;

/**
 * LDEV-7143: the multipart uploads of a bucket that are neither completed nor aborted
 * 
 * s3ListMultipartUploads( bucketNameOrPath, prefix, accessKeyId, secretAccessKey, host, timeout,
 * maxResults )
 */
public class S3ListMultipartUploads extends S3Function {

	private static final long serialVersionUID = -3517925468403528842L;

	@Override
	public Object invoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length < 1 || args.length > 7) throw eng.getExceptionUtil().createFunctionException(pc, "S3ListMultipartUploads", 1, 7, args.length);

		String bucketNameOrPath = cast.toString(args[0]);
		String prefix = args.length > 1 && !isEmpty(args[1]) ? cast.toString(args[1]) : null;
		String accessKeyId = args.length > 2 && args[2] != null ? cast.toString(args[2]) : null;
		String secretAccessKey = args.length > 3 && args[3] != null ? cast.toString(args[3]) : null;
		String host = args.length > 4 && args[4] != null ? cast.toString(args[4]) : null;
		double timeout = args.length > 5 && !isEmpty(args[5]) ? cast.toDoubleValue(args[5]) : 0;
		long maxResults = args.length > 6 && !isEmpty(args[6]) ? cast.toLongValue(args[6]) : 0;
		if (maxResults < 0) throw eng.getExceptionUtil().createFunctionException(pc, "S3ListMultipartUploads", 7, "maxResults", "maxResults must be 0 or more", null);

		try {
			PropsAndEndpoint pae = extractFromPath(eng, bucketNameOrPath, null, accessKeyId, secretAccessKey, host);
			// the object part of a path is the prefix
			if (prefix == null && !Util.isEmpty(pae.objectName, true)) prefix = pae.objectName;
			S3 s3 = S3.getInstance(pae.props != null ? pae.props : toS3Properties(pc, accessKeyId, secretAccessKey, host), toTimeout(timeout), pc.getConfig());
			return s3.listMultipartUploads(pae.bucketName, prefix, maxResults);
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
	}
}
