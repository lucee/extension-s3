package org.lucee.extension.resource.s3.function;

import org.lucee.extension.resource.s3.S3Util;
import org.lucee.extension.resource.s3.S3;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.type.Struct;
import lucee.runtime.type.dt.DateTime;
import lucee.runtime.util.Cast;

public class S3GeneratePresignedURL extends S3Function {

	private static final long serialVersionUID = 1L;

	@Override
	protected int argumentCount() {
		return 24;
	}

	@Override
	protected Object doInvoke(PageContext pc, Object[] args) throws PageException {

		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length < 1 || args.length > 24) throw eng.getExceptionUtil().createFunctionException(pc, "S3GeneratePresignedURL", 1, 24, args.length);
		String tmp;

		// required
		String bucketNameOrPath = cast.toString(args[0]);

		// optional
		String objectName = args.length > 1 && args[1] != null ? cast.toString(args[1]) : null;
		DateTime expireDate = args.length > 2 && args[2] != null ? cast.toDateTime(args[2], pc.getTimeZone()) : null;
		String httpMethod = args.length > 3 && args[3] != null ? cast.toString(args[3]) : null;
		String sseAlgorithm = args.length > 4 && args[4] != null ? cast.toString(args[4]) : null;
		String sseCustomerKey = args.length > 5 && args[5] != null ? cast.toString(args[5]) : null;
		String checksum = args.length > 6 && args[6] != null ? cast.toString(args[6]) : null;
		String contentType = args.length > 7 && args[7] != null ? cast.toString(args[7]) : null;
		String contentDisposition = args.length > 8 && args[8] != null ? cast.toString(args[8]) : null;
		String contentEncoding = args.length > 9 && args[9] != null ? cast.toString(args[9]) : null;
		String versionId = args.length > 10 && args[10] != null ? cast.toString(args[10]) : null;
		Boolean zeroByteContent = args.length > 11 && !isEmpty(args[11]) ? cast.toBoolean(args[11]) : null;
		Struct customResponseHeaders = args.length > 12 && !isEmpty(args[12]) ? cast.toStruct(args[12]) : null;
		String accessKeyId = args.length > 13 && args[13] != null ? cast.toString(args[13]) : null;
		String secretAccessKey = args.length > 14 && args[14] != null ? cast.toString(args[14]) : null;
		String host = args.length > 15 && args[15] != null ? cast.toString(args[15]) : null;
		double timeout = args.length > 16 && !isEmpty(args[16]) ? cast.toDoubleValue(args[16]) : 0;
		String cacheControl = args.length > 17 && args[17] != null ? cast.toString(args[17]) : null;
		String expires = args.length > 18 && args[18] != null ? cast.toString(args[18]) : null;
		String contentLanguage = args.length > 19 && args[19] != null ? cast.toString(args[19]) : null;
		Struct requestHeaders = args.length > 20 && !isEmpty(args[20]) ? cast.toStruct(args[20]) : null;
		Object acl = args.length > 21 && !isEmpty(args[21]) ? args[21] : null;
		// LDEV-7143: presigned URL of a part of a multipart upload
		String uploadId = args.length > 22 && !isEmpty(args[22]) ? cast.toString(args[22]) : null;
		// 0 (the default of the function definition) means not set
		int nr = args.length > 23 && !isEmpty(args[23]) ? cast.toIntValue(args[23]) : 0;
		Integer partNumber = nr == 0 ? null : Integer.valueOf(nr);

		// for backward compatibility, when host was not existing
		if (eng.getDecisionUtil().isNumber(host)) {
			timeout = eng.getCastUtil().toDoubleValue(host);
			host = null;
		}
		try {
			PropsAndEndpoint pae = extractFromPath(eng, bucketNameOrPath, objectName, accessKeyId, secretAccessKey, host);

			// create S3 Instance
			S3 s3 = getS3(pae.props != null ? pae.props : toS3Properties(pc, accessKeyId, secretAccessKey, host), timeout, pc.getConfig());
			return s3.generatePresignedURL(pae.bucketName, pae.objectName, expireDate, httpMethod, sseAlgorithm, sseCustomerKey, checksum, contentType, contentDisposition,
					contentEncoding, versionId, zeroByteContent, customResponseHeaders, cacheControl, expires, contentLanguage, requestHeaders, acl, uploadId, partNumber).toExternalForm();
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
	}

}