package org.lucee.extension.resource.s3.function;

import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.S3Util;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.util.Cast;

/**
 * LDEV-7143: the parts uploaded so far for a multipart upload
 * 
 * s3ListParts( bucketNameOrPath, objectName, uploadId, accessKeyId, secretAccessKey, host, timeout,
 * maxResults )
 */
public class S3ListParts extends S3Function {

	private static final long serialVersionUID = 8803716355205718474L;

	@Override
	public Object invoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length < 3 || args.length > 8) throw eng.getExceptionUtil().createFunctionException(pc, "S3ListParts", 3, 8, args.length);

		String bucketNameOrPath = cast.toString(args[0]);
		String objectName = !isEmpty(args[1]) ? cast.toString(args[1]) : null;
		String uploadId = !isEmpty(args[2]) ? cast.toString(args[2]).trim() : null;
		String accessKeyId = args.length > 3 && args[3] != null ? cast.toString(args[3]) : null;
		String secretAccessKey = args.length > 4 && args[4] != null ? cast.toString(args[4]) : null;
		String host = args.length > 5 && args[5] != null ? cast.toString(args[5]) : null;
		double timeout = args.length > 6 && !isEmpty(args[6]) ? cast.toDoubleValue(args[6]) : 0;
		long maxResults = args.length > 7 && !isEmpty(args[7]) ? cast.toLongValue(args[7]) : 0;

		if (uploadId == null) throw eng.getExceptionUtil().createFunctionException(pc, "S3ListParts", 3, "uploadId", "the upload id is required", null);
		if (maxResults < 0) throw eng.getExceptionUtil().createFunctionException(pc, "S3ListParts", 8, "maxResults", "maxResults must be 0 or more", null);
		try {
			PropsAndEndpoint pae = extractFromPath(eng, bucketNameOrPath, objectName, accessKeyId, secretAccessKey, host);
			S3 s3 = S3.getInstance(pae.props != null ? pae.props : toS3Properties(pc, accessKeyId, secretAccessKey, host), toTimeout(timeout), pc.getConfig());
			return s3.listParts(pae.bucketName, pae.objectName, uploadId, maxResults);
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
	}
}
