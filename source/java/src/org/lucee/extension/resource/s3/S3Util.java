package org.lucee.extension.resource.s3;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.Collection;
import java.util.List;

import software.amazon.awssdk.core.ResponseInputStream;

import lucee.commons.io.res.Resource;
import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.loader.util.Util;
import lucee.runtime.PageContext;
import lucee.runtime.config.Config;
import lucee.runtime.exp.PageException;
import lucee.runtime.type.Struct;
import lucee.runtime.util.Creation;

public class S3Util {
	private static final Class[] EMPTY_CLASS = new Class[0];
	private static final Object[] EMPTY_OBJ = new Object[0];
	private static Method pcGetLogNames;
	private static Method configGetLogNames;

	// maximum time (ms) of one request to S3 for the current call, see S3HttpPoolMonitor.beforeExecution
	private static final ThreadLocal<Long> REQUEST_TIMEOUT = new ThreadLocal<Long>();

	/**
	 * @return the request timeout (ms) of the current call or null if there is none
	 */
	public static Long getRequestTimeout() {
		return REQUEST_TIMEOUT.get();
	}

	/**
	 * sets the request timeout (ms) for the current thread, null or a value of 0 or less removes it
	 */
	public static void setRequestTimeout(Long ms) {
		if (ms == null || ms.longValue() <= 0) REQUEST_TIMEOUT.remove();
		else REQUEST_TIMEOUT.set(ms);
	}

	/**
	 * true if the throwable (or one of its causes) is a request or client execution timeout of the AWS
	 * SDK
	 */
	public static boolean isRequestTimeout(Throwable t) {
		int depth = 0;
		while (t != null && depth++ < 20) {
			if (t instanceof software.amazon.awssdk.core.exception.ApiCallTimeoutException || t instanceof software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException) return true;
			String name = t.getClass().getName();
			if (name.endsWith(".HttpRequestTimeoutException") || name.endsWith(".ClientExecutionTimeoutException")) return true;
			String msg = t.getMessage();
			if (msg != null && (msg.contains("did not complete before the request timeout configuration") || msg.contains("did not complete before the specified timeout configuration")
					|| msg.contains("Client execution did not complete before the specified timeout configuration")))
				return true;
			if (t.getCause() == t) break;
			t = t.getCause();
		}
		return false;
	}

	public static String getSystemPropOrEnvVar(String name, String defaultValue) {
		// env
		String value = System.getenv(name);
		if (!Util.isEmpty(value)) return value;

		// prop
		value = System.getProperty(name);
		if (!Util.isEmpty(value)) return value;

		// env 2
		name = name.replace('.', '_').toUpperCase();
		value = System.getenv(name);
		if (!Util.isEmpty(value)) return value;

		return defaultValue;
	}

	/** Cache-key marker when no explicit access key/secret is set and the AWS default credentials provider chain is used (LDEV-7042). */
	public static final String DEFAULT_CREDENTIALS_CACHE_KEY = "__AWS_DEFAULT_CHAIN__";

	public static boolean hasExplicitCredentials(String accessKeyId, String secretAccessKey) {
		return !Util.isEmpty(accessKeyId, true) && !Util.isEmpty(secretAccessKey, true);
	}

	public static String credentialsCacheKey(String accessKeyId, String secretAccessKey) {
		if (!hasExplicitCredentials(accessKeyId, secretAccessKey)) return DEFAULT_CREDENTIALS_CACHE_KEY;
		return accessKeyId + ":" + secretAccessKey;
	}

	public static boolean sameCredentials(String accessKeyId1, String secretAccessKey1, String accessKeyId2, String secretAccessKey2) {
		return credentialEquals(accessKeyId1, accessKeyId2) && credentialEquals(secretAccessKey1, secretAccessKey2);
	}

	private static boolean credentialEquals(String a, String b) {
		boolean aEmpty = Util.isEmpty(a, true);
		boolean bEmpty = Util.isEmpty(b, true);
		if (aEmpty || bEmpty) return aEmpty && bEmpty;
		return a.equals(b);
	}


	/** true when host is empty or the AWS default, i.e. it was not set as a custom endpoint */
	public static boolean isUnsetOrDefaultHost(String host) {
		return Util.isEmpty(host, true) || S3.DEFAULT_HOST.equalsIgnoreCase(host);
	}

	public static String extractLocationFromHostIfNecessary(String location, String host) {
		if (!Util.isEmpty(location, true)) return location.trim();
		if (!Util.isEmpty(host, true) && host.startsWith("s3.")) {
			for (String p: S3.PROVIDERS) {
				host = host.trim();
				if (host.endsWith(p)) {
					if (host.length() - p.length() < 3) continue;
					return host.substring(3, host.length() - p.length());
				}
			}
		}
		return null;
	}

	public static String removeLocationFromHostIfNecessary(String host) {
		if (!Util.isEmpty(host, true) && host.startsWith("s3.")) {
			for (String p: S3.PROVIDERS) {
				host = host.trim();
				if (host.endsWith(p)) {
					if (host.length() - p.length() < 3) continue;
					return "s3" + p;
				}
			}
		}
		return host;
	}

	public static String removeSecret(S3 s3, String msg) {
		String secret = s3.getSecretAccessKey();
		if (Util.isEmpty(secret, true) || msg == null) return msg;
		return CFMLEngineFactory.getInstance().getStringUtil().replace(msg, secret, "...", false, true);
	}

	public static String removeSecret(Resource res, String msg) {
		if (res instanceof S3Resource) {
			return ((S3Resource) res).removeSecret(msg);
		}
		return msg;
	}

	// java.util.Collection<String> getLogNames()
	public static java.util.Collection<String> getLogNames(PageContext pc) throws PageException {
		try {
			if (pcGetLogNames == null || pcGetLogNames.getDeclaringClass() != pc.getClass()) pcGetLogNames = pc.getClass().getMethod("getLogNames", EMPTY_CLASS);
			return (Collection<String>) pcGetLogNames.invoke(pc, EMPTY_OBJ);
		}
		catch (Exception e) {
			throw CFMLEngineFactory.getInstance().getCastUtil().toPageException(e);
		}
	}

	// public String[] getLogNames() {
	public static String[] getLogNames(Config config) throws PageException {
		try {
			if (configGetLogNames == null || configGetLogNames.getDeclaringClass() != config.getClass())
				configGetLogNames = config.getClass().getMethod("getLogNames", EMPTY_CLASS);
			return (String[]) configGetLogNames.invoke(config, EMPTY_OBJ);
		}
		catch (Exception e) {
			throw CFMLEngineFactory.getInstance().getCastUtil().toPageException(e);
		}
	}

	/**
	 * Converts an exception to the exception thrown to CFML. When the exception is (or is caused by) a
	 * S3Exception, the details are available in the catch block: errorCode (the code of the service, like
	 * NoSuchKey or AccessDenied) and additional.statusCode, additional.requestId,
	 * additional.extendedRequestId, additional.bucket and additional.objectName (those only when known).
	 * The type and the message are not changed.
	 */
	public static PageException toPageException(Throwable t) {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		PageException pe = eng.getCastUtil().toPageException(t);
		S3Exception s3e = null;
		Throwable c = t;
		for (int i = 0; c != null && i < 10; i++) {
			if (c instanceof S3Exception) {
				s3e = (S3Exception) c;
				break;
			}
			c = c.getCause();
		}
		if (s3e == null) return pe;

		String ec = s3e.getPublicErrorCode();
		if (!Util.isEmpty(ec, true)) pe.setErrorCode(ec);
		Creation creator = eng.getCreationUtil();
		Struct additional = pe.getAdditional();
		if (s3e.getStatusCode() > 0) additional.setEL(creator.createKey("statusCode"), Double.valueOf(s3e.getStatusCode()));
		if (!Util.isEmpty(s3e.getRequestId(), true)) additional.setEL(creator.createKey("requestId"), s3e.getRequestId());
		if (!Util.isEmpty(s3e.getExtendedRequestId(), true)) additional.setEL(creator.createKey("extendedRequestId"), s3e.getExtendedRequestId());
		if (!Util.isEmpty(s3e.getBucketName(), true)) additional.setEL(creator.createKey("bucket"), s3e.getBucketName());
		if (!Util.isEmpty(s3e.getObjectName(), true)) additional.setEL(creator.createKey("objectName"), s3e.getObjectName());
		return pe;
	}

	public static void closeS3Object(ResponseInputStream<?> obj) {
		if (obj == null) return;
		try {
			obj.close();
		}
		catch (IOException e) {
			// connection release is best-effort
		}
	}

	public static void closeS3Objects(List<? extends ResponseInputStream<?>> objects) {
		if (objects == null || objects.isEmpty()) return;
		for (ResponseInputStream<?> obj: objects) {
			closeS3Object(obj);
		}
	}
}
