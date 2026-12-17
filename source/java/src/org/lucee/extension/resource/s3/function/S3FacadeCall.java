package org.lucee.extension.resource.s3.function;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Map.Entry;

import org.lucee.extension.resource.s3.facade.FacadeSupport;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.type.Collection;
import lucee.runtime.type.Struct;
import lucee.runtime.util.Cast;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;

/**
 * Internal (hidden) function used by the component org.lucee.extension.s3.S3Client (LDEV-7168), not meant to be called
 * directly. Signs and sends raw S3 REST requests, presigns URLs and resolves credentials and the default region.
 */
public class S3FacadeCall extends S3Function {

	private static final long serialVersionUID = 4120468123563386213L;

	@Override
	public Object invoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		if (args.length < 1 || args.length > 2) throw eng.getExceptionUtil().createFunctionException(pc, "S3FacadeCall", 1, 2, args.length);
		Cast cast = eng.getCastUtil();
		String action = cast.toString(args[0]).trim().toLowerCase();
		Struct sct = args.length > 1 ? cast.toStruct(args[1]) : eng.getCreationUtil().createStruct();
		try {
			switch (action) {
			case "region":
				return FacadeSupport.defaultRegion();
			case "credentials": {
				Struct res = eng.getCreationUtil().createStruct();
				for (Entry<String, String> e: FacadeSupport.credentialsAsMap(credentials(cast, sct)).entrySet()) {
					res.setEL(e.getKey(), e.getValue());
				}
				return res;
			}
			case "sign":
				return FacadeSupport.sign(str(cast, sct, "awsSecretKey"), str(cast, sct, "dateShort"), str(cast, sct, "region"), str(cast, sct, "service"),
						str(cast, sct, "stringToSign"));
			case "presign":
				return FacadeSupport.presign(str(cast, sct, "method"), bool(cast, sct, "ssl"), str(cast, sct, "host"), str(cast, sct, "path"), map(cast, sct, "query"),
						str(cast, sct, "region"), credentials(cast, sct), (long) cast.toDoubleValue(sct.get("expires", 300)));
			case "request": {
				Object body = sct.get("body", null);
				byte[] bytes = (body == null || (body instanceof String && ((String) body).isEmpty())) ? null : cast.toBinary(body);
				Map<String, Object> r = FacadeSupport.execute(str(cast, sct, "method"), bool(cast, sct, "ssl"), str(cast, sct, "host"), str(cast, sct, "path"),
						map(cast, sct, "query"), map(cast, sct, "headers"), bytes, str(cast, sct, "region"), credentials(cast, sct),
						(long) cast.toDoubleValue(sct.get("timeout", 0)));
				Struct res = eng.getCreationUtil().createStruct();
				res.setEL("statusCode", r.get("statusCode"));
				res.setEL("statusText", r.get("statusText"));
				Struct headers = eng.getCreationUtil().createStruct();
				@SuppressWarnings("unchecked")
				Map<String, String> rh = (Map<String, String>) r.get("headers");
				for (Entry<String, String> e: rh.entrySet()) {
					headers.setEL(e.getKey(), e.getValue());
				}
				res.setEL("headers", headers);
				res.setEL("body", r.get("body"));
				return res;
			}
			default:
				throw eng.getExceptionUtil().createApplicationException("invalid action [" + action + "]");
			}
		}
		catch (PageException pe) {
			throw pe;
		}
		catch (Exception e) {
			throw cast.toPageException(e);
		}
	}

	private static AwsCredentialsIdentity credentials(Cast cast, Struct sct) throws PageException {
		return FacadeSupport.credentials(str(cast, sct, "awsKey"), str(cast, sct, "awsSecretKey"), str(cast, sct, "token"));
	}

	private static String str(Cast cast, Struct sct, String key) throws PageException {
		Object o = sct.get(key, null);
		return o == null ? "" : cast.toString(o);
	}

	private static boolean bool(Cast cast, Struct sct, String key) throws PageException {
		Object o = sct.get(key, null);
		return o == null || cast.toBooleanValue(o);
	}

	private static Map<String, String> map(Cast cast, Struct sct, String key) throws PageException {
		Map<String, String> m = new LinkedHashMap<>();
		Object o = sct.get(key, null);
		if (o == null) return m;
		Struct s = cast.toStruct(o);
		for (Collection.Key k: s.keys()) {
			Object v = s.get(k, null);
			m.put(k.getString(), v == null ? "" : cast.toString(v));
		}
		return m;
	}
}
