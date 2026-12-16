package org.lucee.extension.resource.s3.function;

import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.S3Util;

import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.util.Cast;

public class S3Read extends S3Function {

	private static final long serialVersionUID = 811465114006696746L;

	public static String call(PageContext pc, String bucketName, String objectName, String charset, String accessKeyId, String secretAccessKey, String host, double timeout)
			throws PageException {
		return call(pc, bucketName, objectName, charset, accessKeyId, secretAccessKey, host, timeout, null, null);
	}

	public static String call(PageContext pc, String bucketName, String objectName, String charset, String accessKeyId, String secretAccessKey, String host, double timeout,
			Object range, String versionId) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		// for backward compatibility, when host was not existing
		if (eng.getDecisionUtil().isNumber(host)) {
			timeout = eng.getCastUtil().toDoubleValue(host);
			host = null;
		}
		ResponseInputStream<GetObjectResponse> obj = null;
		try {
			// create S3 Instance
			S3 s3 = getS3(toS3Properties(pc, accessKeyId, secretAccessKey, host), timeout, pc.getConfig());
			obj = s3.getData(bucketName, objectName, toRange(range), versionId);

			// copy data
			return eng.getIOUtil().toString(obj.getObjectContent(), toCharset(pc, charset));

		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
		finally {
			S3Util.closeS3Object(obj);
		}
	}

	@Override
	protected int argumentCount() {
		return 9;
	}

	@Override
	protected Object doInvoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine engine = CFMLEngineFactory.getInstance();
		Cast cast = engine.getCastUtil();

		if (args.length == 9 || args.length == 8)
			return call(pc, cast.toString(args[0]), cast.toString(args[1]), cast.toString(args[2]), cast.toString(args[3]), cast.toString(args[4]), cast.toString(args[5]),
					cast.toDoubleValue(args[6]), args[7], args.length == 9 ? cast.toString(args[8], null) : null);
		if (args.length == 7) return call(pc, cast.toString(args[0]), cast.toString(args[1]), cast.toString(args[2]), cast.toString(args[3]), cast.toString(args[4]),
				cast.toString(args[5]), cast.toDoubleValue(args[6]));
		if (args.length == 6)
			return call(pc, cast.toString(args[0]), cast.toString(args[1]), cast.toString(args[2]), cast.toString(args[3]), cast.toString(args[4]), cast.toString(args[5]), 0);
		if (args.length == 5) return call(pc, cast.toString(args[0]), cast.toString(args[1]), cast.toString(args[2]), cast.toString(args[3]), cast.toString(args[4]), null, 0);
		if (args.length == 4) return call(pc, cast.toString(args[0]), cast.toString(args[1]), cast.toString(args[2]), cast.toString(args[3]), null, null, 0);
		if (args.length == 3) return call(pc, cast.toString(args[0]), cast.toString(args[1]), cast.toString(args[2]), null, null, null, 0);
		if (args.length == 2) return call(pc, cast.toString(args[0]), cast.toString(args[1]), null, null, null, null, 0);

		throw engine.getExceptionUtil().createFunctionException(pc, "S3Read", 2, 9, args.length);
	}
}