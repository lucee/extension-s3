package org.lucee.extension.resource.s3;

import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/**
 * LDEV-7163: conditions of a write (arguments ifNoneMatch and ifMatch of s3Write and s3Upload), valid for the
 * current call only. ifNoneMatch "*" writes only when the object does not exist, ifMatch writes only when the
 * current object has that ETag.
 */
public final class WriteConditions {

	private static final ThreadLocal<WriteConditions> CURRENT = new ThreadLocal<WriteConditions>();

	final String ifNoneMatch;
	final String ifMatch;

	private WriteConditions(String ifNoneMatch, String ifMatch) {
		this.ifNoneMatch = ifNoneMatch;
		this.ifMatch = ifMatch;
	}

	/**
	 * builds the conditions from the raw argument values.
	 *
	 * @param ifNoneMatch null, a boolean or a string ("*", "true", "false")
	 * @param ifMatch null or an ETag, with or without quotes
	 * @return the conditions, or null when neither is set
	 */
	public static WriteConditions of(Object ifNoneMatch, Object ifMatch) throws S3Exception {
		String none = null;
		if (ifNoneMatch instanceof Boolean) {
			if (((Boolean) ifNoneMatch).booleanValue()) none = "*";
		}
		else if (ifNoneMatch != null) {
			String s = ifNoneMatch.toString().trim();
			if (!s.isEmpty() && !s.equalsIgnoreCase("false") && !s.equalsIgnoreCase("no")) {
				if (s.equals("*") || s.equalsIgnoreCase("true") || s.equalsIgnoreCase("yes")) none = "*";
				else throw new S3Exception("invalid value [" + s + "] for the argument [ifNoneMatch], valid values are [true, false, *]");
			}
		}
		String match = null;
		if (ifMatch != null) {
			String s = ifMatch.toString().trim();
			if (!s.isEmpty()) {
				if (s.length() >= 2 && s.startsWith("\"") && s.endsWith("\"")) s = s.substring(1, s.length() - 1);
				match = "\"" + s + "\"";
			}
		}
		if (none != null && match != null) throw new S3Exception("ifNoneMatch and ifMatch can not be used together");
		if (none == null && match == null) return null;
		return new WriteConditions(none, match);
	}

	public static WriteConditions current() {
		return CURRENT.get();
	}

	public static WriteConditions set(WriteConditions c) {
		WriteConditions prev = CURRENT.get();
		if (c == null) CURRENT.remove();
		else CURRENT.set(c);
		return prev;
	}

	public static void restore(WriteConditions prev) {
		if (prev == null) CURRENT.remove();
		else CURRENT.set(prev);
	}

	static void apply(PutObjectRequest.Builder b) {
		WriteConditions c = CURRENT.get();
		if (c == null) return;
		if (c.ifNoneMatch != null) b.ifNoneMatch(c.ifNoneMatch);
		if (c.ifMatch != null) b.ifMatch(c.ifMatch);
	}

	static void apply(CompleteMultipartUploadRequest.Builder b) {
		WriteConditions c = CURRENT.get();
		if (c == null) return;
		if (c.ifNoneMatch != null) b.ifNoneMatch(c.ifNoneMatch);
		if (c.ifMatch != null) b.ifMatch(c.ifMatch);
	}

	/** the error for a failed condition (412 or 409), null when the exception is not a failed condition */
	static S3Exception toConditionError(software.amazon.awssdk.services.s3.model.S3Exception se, String bucketName, String objectName) {
		WriteConditions c = CURRENT.get();
		if (c == null) return null;
		int status = se.statusCode();
		// Amazon S3 answers If-Match on an object that does not exist with 404 NoSuchKey
		boolean missing = status == 404 && c.ifMatch != null && "NoSuchKey".equals(se.awsErrorDetails() == null ? null : se.awsErrorDetails().errorCode());
		if (status != 412 && status != 409 && !missing) return null;
		String where = "[" + bucketName + "/" + objectName + "]";
		String msg;
		if (status == 409) msg = "conditional write of object " + where + " failed, a conflicting write is in progress";
		else if (c.ifNoneMatch != null) msg = "object " + where + " already exists (ifNoneMatch)";
		else msg = "object " + where + " has changed or does not exist, ETag does not match [" + c.ifMatch.replace("\"", "") + "] (ifMatch)";
		S3Exception e = new S3Exception(msg, se);
		e.setServiceDetails(se);
		e.setLocation(bucketName, objectName);
		return e;
	}
}
