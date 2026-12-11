package org.lucee.extension.resource.s3.function;

import org.lucee.extension.resource.s3.S3Util;
import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.listener.ComponentListListener;
import org.lucee.extension.resource.s3.listener.ListListener;
import org.lucee.extension.resource.s3.listener.UDFListListener;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.runtime.Component;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.type.UDF;
import lucee.runtime.util.Cast;

public class S3ListBucket extends S3Function {

	private static final long serialVersionUID = 3486553628255584848L;

	@Override
	protected int argumentCount() {
		return 11;
	}

	@Override
	protected Object doInvoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length < 1 || args.length > 11) throw eng.getExceptionUtil().createFunctionException(pc, "S3ListBucket", 1, 11, args.length);

		// required
		String bucketName = cast.toString(args[0]);

		// optional
		Object listener = args.length > 1 && args[1] != null ? args[1] : null;
		int blockSize = args.length > 2 && args[2] != null ? cast.toIntValue(args[2]) : 1000;
		String accessKeyId = args.length > 3 && args[3] != null ? cast.toString(args[3]) : null;
		String secretAccessKey = args.length > 4 && args[4] != null ? cast.toString(args[4]) : null;
		String host = args.length > 5 && args[5] != null ? cast.toString(args[5]) : null;
		double timeout = args.length > 6 && !isEmpty(args[6]) ? cast.toDoubleValue(args[6]) : 0;
		String delimiter = args.length > 7 && !isEmpty(args[7]) ? cast.toString(args[7]) : null;
		String startAfter = args.length > 8 && !isEmpty(args[8]) ? cast.toString(args[8]) : null;
		long maxResults = args.length > 9 && !isEmpty(args[9]) ? cast.toLongValue(args[9]) : 0;
		if (args.length > 9 && !isEmpty(args[9]) && maxResults < 0)
			throw eng.getExceptionUtil().createFunctionException(pc, "S3ListBucket", 10, "maxResults", "invalid value [" + args[9] + "], it needs to be a number of 0 or more", "");
		String prefix = args.length > 10 && !isEmpty(args[10]) ? cast.toString(args[10]) : null;

		// validate

		try {
			S3 s3 = getS3(toS3Properties(pc, accessKeyId, secretAccessKey, host), timeout, pc.getConfig());

			// no listener
			if (listener == null) {
				return s3.listObjectsAsQuery(bucketName, blockSize, null, delimiter, startAfter, maxResults, prefix);
			}
			else {
				ListListener list = toListener(eng, pc, listener);
				list.before();
				s3.listObjectsAsQuery(bucketName, blockSize, toListener(eng, pc, listener), delimiter, startAfter, maxResults, prefix);
				list.after();
			}
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
		return null;
	}

	private ListListener toListener(CFMLEngine eng, PageContext pc, Object listener) throws PageException {
		if (listener instanceof UDF) {
			return new UDFListListener(eng, pc, (UDF) listener);
		}
		if (listener instanceof Component) {
			return new ComponentListListener(eng, pc, (Component) listener);
		}
		throw CFMLEngineFactory.getInstance().getExceptionUtil().createFunctionException(pc, "S3ListBucket", 2, "listener",
				"invalid listener type [" + listener.getClass().getName() + "], only functions and components are supported as listeners", "");
	}
}