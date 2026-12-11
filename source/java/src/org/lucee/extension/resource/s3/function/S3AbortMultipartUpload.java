package org.lucee.extension.resource.s3.function;

import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.S3Util;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.util.Cast;

/**
 * LDEV-7143: aborts a multipart upload
 * 
 * s3AbortMultipartUpload( bucketNameOrPath, objectName, uploadId, accessKeyId, secretAccessKey,
 * host, timeout, ignoreMissing )
 */
public class S3AbortMultipartUpload extends S3Function {

	private static final long serialVersionUID = 6250874117735870213L;

	@Override
	public Object invoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length < 3 || args.length > 8) throw eng.getExceptionUtil().createFunctionException(pc, "S3AbortMultipartUpload", 3, 8, args.length);

		String bucketNameOrPath = cast.toString(args[0]);
		String objectName = !isEmpty(args[1]) ? cast.toString(args[1]) : null;
		String uploadId = !isEmpty(args[2]) ? cast.toString(args[2]).trim() : null;
		String accessKeyId = args.length > 3 && args[3] != null ? cast.toString(args[3]) : null;
		String secretAccessKey = args.length > 4 && args[4] != null ? cast.toString(args[4]) : null;
		String host = args.length > 5 && args[5] != null ? cast.toString(args[5]) : null;
		double timeout = args.length > 6 && !isEmpty(args[6]) ? cast.toDoubleValue(args[6]) : 0;
		boolean ignoreMissing = args.length > 7 && !isEmpty(args[7]) ? cast.toBooleanValue(args[7]) : false;

		if (uploadId == null) throw eng.getExceptionUtil().createFunctionException(pc, "S3AbortMultipartUpload", 3, "uploadId", "the upload id is required", null);
		try {
			PropsAndEndpoint pae = extractFromPath(eng, bucketNameOrPath, objectName, accessKeyId, secretAccessKey, host);
			S3 s3 = S3.getInstance(pae.props != null ? pae.props : toS3Properties(pc, accessKeyId, secretAccessKey, host), toTimeout(timeout), pc.getConfig());
			s3.abortMultipartUpload(pae.bucketName, pae.objectName, uploadId, ignoreMissing);
			return null;
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
	}
}
