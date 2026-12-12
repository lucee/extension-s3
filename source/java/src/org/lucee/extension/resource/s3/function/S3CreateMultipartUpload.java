package org.lucee.extension.resource.s3.function;

import org.lucee.extension.resource.s3.AccessControlListUtil;
import org.lucee.extension.resource.s3.ObjectOptions;
import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.S3Util;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.loader.util.Util;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.util.Cast;

/**
 * LDEV-7143: starts a multipart upload, returns the upload id
 * 
 * s3CreateMultipartUpload( bucketNameOrPath, objectName, mimeType, acl, location, accessKeyId,
 * secretAccessKey, host, timeout, metadata, headers, storageClass )
 */
public class S3CreateMultipartUpload extends S3Function {

	private static final long serialVersionUID = 3071146329158305743L;

	@Override
	public Object invoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length < 1 || args.length > 12) throw eng.getExceptionUtil().createFunctionException(pc, "S3CreateMultipartUpload", 1, 12, args.length);

		String bucketNameOrPath = cast.toString(args[0]);
		String objectName = args.length > 1 && !isEmpty(args[1]) ? cast.toString(args[1]) : null;
		String mimeType = args.length > 2 && !isEmpty(args[2]) ? cast.toString(args[2]) : null;
		Object objACL = args.length > 3 && !isEmpty(args[3]) ? args[3] : null;
		String location = args.length > 4 && !isEmpty(args[4]) ? cast.toString(args[4]).trim() : null;
		String accessKeyId = args.length > 5 && args[5] != null ? cast.toString(args[5]) : null;
		String secretAccessKey = args.length > 6 && args[6] != null ? cast.toString(args[6]) : null;
		String host = args.length > 7 && args[7] != null ? cast.toString(args[7]) : null;
		double timeout = args.length > 8 && !isEmpty(args[8]) ? cast.toDoubleValue(args[8]) : 0;
		ObjectOptions opts = toObjectOptions(pc, "S3CreateMultipartUpload", 10, args.length > 9 ? args[9] : null, args.length > 10 ? args[10] : null,
				args.length > 11 ? args[11] : null);
		opts = (ObjectOptions) resolveContentType(pc, "S3CreateMultipartUpload", 3, mimeType, opts, false)[0];

		try {
			Object acl = objACL != null ? AccessControlListUtil.toAccessControlList(objACL) : null;
			PropsAndEndpoint pae = extractFromPath(eng, bucketNameOrPath, objectName, accessKeyId, secretAccessKey, host);
			if (Util.isEmpty(pae.objectName, true)) throw eng.getExceptionUtil().createFunctionException(pc, "S3CreateMultipartUpload", 2, "objectName", "the object name is required", null);
			S3 s3 = S3.getInstance(pae.props != null ? pae.props : toS3Properties(pc, accessKeyId, secretAccessKey, host), toTimeout(timeout), pc.getConfig());
			return s3.createMultipartUpload(pae.bucketName, pae.objectName, acl, location, opts);
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
	}
}
