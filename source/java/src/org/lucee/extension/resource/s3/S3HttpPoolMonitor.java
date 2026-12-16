package org.lucee.extension.resource.s3;

import java.util.concurrent.atomic.AtomicInteger;

import lucee.commons.io.log.Log;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttribute;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;

/**
 * Tracks in-flight HTTP requests and logs when the connection pool is under pressure or exhausted.
 */
final class S3HttpPoolMonitor implements ExecutionInterceptor {

	private static final long WARN_INTERVAL_MS = 60_000L;
	// set while an attempt of the execution is counted as in flight
	private static final ExecutionAttribute<Boolean> IN_FLIGHT = new ExecutionAttribute<>("LuceeS3InFlight");
	/** true when the request of the execution was sent with HTTP HEAD (such a response has no body) */
	static final ExecutionAttribute<Boolean> HEAD_REQUEST = new ExecutionAttribute<>("LuceeS3HeadRequest");

	private final int maxConnections;
	private final double warnUtilization;
	private final Log log;
	private final String clientLabel;
	private final AtomicInteger inFlight = new AtomicInteger();
	private volatile long lastWarnAt;

	S3HttpPoolMonitor(S3HttpPoolSettings pool, Log log, String clientLabel) {
		this.maxConnections = pool.getEffectiveMaxConnections();
		this.warnUtilization = pool.getWarnUtilization() == null ? S3HttpPoolSettings.DEFAULT_WARN_UTILIZATION : pool.getWarnUtilization().doubleValue();
		this.log = log;
		this.clientLabel = clientLabel;
	}

	// error responses of S3, mapped to whether the request was a HEAD request (weak keys, collected with the exception)
	private static final java.util.Map<Throwable, Boolean> HEAD_FAILURES = java.util.Collections.synchronizedMap(new java.util.WeakHashMap<Throwable, Boolean>());

	/** true when the exception is the error response of an HTTP HEAD request, false when it is known not to be, null when unknown */
	static Boolean isHeadFailure(Throwable e) {
		return HEAD_FAILURES.get(e);
	}

	int getInFlight() {
		return inFlight.get();
	}

	@Override
	public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attrs) {
		attrs.putAttribute(HEAD_REQUEST, Boolean.valueOf(context.httpRequest().method() == software.amazon.awssdk.http.SdkHttpMethod.HEAD));
		// a retry after an attempt that failed before a response was received is still the same request in flight
		if (Boolean.TRUE.equals(attrs.getAttribute(IN_FLIGHT))) return;
		attrs.putAttribute(IN_FLIGHT, Boolean.TRUE);
		int current = inFlight.incrementAndGet();
		if (log == null || warnUtilization <= 0D) return;

		int warnAt = (int) Math.ceil(maxConnections * warnUtilization);
		if (warnAt < 1) warnAt = 1;
		if (current >= warnAt) {
			long now = System.currentTimeMillis();
			if (now - lastWarnAt >= WARN_INTERVAL_MS) {
				lastWarnAt = now;
				String msg = "S3 HTTP connection pool utilization high: " + current + "/" + maxConnections + " in-flight requests"
						+ " (warn threshold " + (int) (warnUtilization * 100) + "%) for client [" + clientLabel + "]";
				if (current >= maxConnections) {
					log.log(Log.LEVEL_ERROR, "S3", msg + "; pool limit reached, further requests may block until a connection is released");
				}
				else {
					log.log(Log.LEVEL_WARN, "S3", msg + "; consider raising [this.vfs.s3.pool.maxConnections] if this persists");
				}
			}
		}
	}

	@Override
	public void afterTransmission(Context.AfterTransmission context, ExecutionAttributes attrs) {
		done(attrs);
	}

	@Override
	public void onExecutionFailure(Context.FailedExecution context, ExecutionAttributes attrs) {
		done(attrs);
		if (context.exception() instanceof software.amazon.awssdk.services.s3.model.S3Exception && context.httpRequest().isPresent()) {
			HEAD_FAILURES.put(context.exception(), Boolean.valueOf(context.httpRequest().get().method() == software.amazon.awssdk.http.SdkHttpMethod.HEAD));
		}
		Throwable e = context.exception();
		if (log == null || e == null) return;
		if (isPoolTimeout(e)) {
			log.log(Log.LEVEL_ERROR, "S3",
					"S3 HTTP connection pool exhausted (timeout waiting for connection from pool) for client [" + clientLabel + "]; "
							+ "in-flight at failure: ~" + inFlight.get() + ", configured maxConnections: " + maxConnections
							+ ". Increase [this.vfs.s3.pool.maxConnections] or reduce concurrent S3 traffic. Cause: " + e.getMessage());
		}
	}

	private void done(ExecutionAttributes attrs) {
		if (Boolean.TRUE.equals(attrs.getAttribute(IN_FLIGHT))) {
			attrs.putAttribute(IN_FLIGHT, Boolean.FALSE);
			inFlight.decrementAndGet();
		}
	}

	static boolean isPoolTimeout(Throwable e) {
		int depth = 0;
		while (e != null && depth++ < 20) {
			String name = e.getClass().getName();
			if (name.endsWith(".ConnectionPoolTimeoutException") || name.endsWith(".ConnectionRequestTimeoutException")) return true;
			String msg = e.getMessage();
			if (msg != null && (msg.indexOf("Timeout waiting for connection from pool") != -1 || msg.indexOf("Timeout deadline") != -1 && msg.indexOf("lease") != -1)) return true;
			if (e.getCause() == e) break;
			e = e.getCause();
		}
		return false;
	}
}
