package org.lucee.extension.resource.s3;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.lucee.extension.resource.s3.S3.S3BucketExists;
import org.lucee.extension.resource.s3.S3.ValidUntilElement;
import org.lucee.extension.resource.s3.S3.ValidUntilMap;
import org.lucee.extension.resource.s3.info.S3BucketWrapper;
import org.lucee.extension.resource.s3.info.S3Info;
import org.lucee.extension.resource.s3.region.RegionFactory;
import org.lucee.extension.resource.s3.region.RegionFactory.Region;

import software.amazon.awssdk.services.s3.model.AccessControlPolicy;

import lucee.commons.io.log.Log;

class S3Cache {

	final Harakiri harakiri;
	ValidUntilMap<S3BucketWrapper> buckets;
	Map<String, S3BucketExists> existBuckets;
	final Map<String, ValidUntilMap<S3Info>> objects = new ConcurrentHashMap<String, ValidUntilMap<S3Info>>();
	final Map<String, ValidUntilElement<AccessControlPolicy>> accessControlLists = new ConcurrentHashMap<String, ValidUntilElement<AccessControlPolicy>>();
	final Map<String, Region> regions = new ConcurrentHashMap<String, Region>();
	final Map<String, Region> bucketRegions = new ConcurrentHashMap<String, Region>();
	final Map<String, S3Info> exists = new ConcurrentHashMap<String, S3Info>();

	/**
	 * the largest lifetime of a reader of this cache (S3 instances with different cache lifetimes share
	 * one cache), entries older than that are removed by the cleanup. Capped by
	 * lucee.s3.cache.maxLifetime (ms, default 1 hour).
	 */
	private volatile long maxLifetime = 0;
	static final long MAX_LIFETIME_CAP = toCap(S3Util.getSystemPropOrEnvVar("lucee.s3.cache.maxLifetime", null));

	private static long toCap(String str) {
		if (str != null) {
			try {
				long l = Long.parseLong(str.trim());
				if (l > 0) return l;
			}
			catch (NumberFormatException e) {}
		}
		return 3600000L;
	}

	void registerLifetime(long lifetime) {
		long l = Math.min(lifetime, MAX_LIFETIME_CAP);
		if (l > maxLifetime) {
			synchronized (this) {
				if (l > maxLifetime) maxLifetime = l;
			}
		}
	}

	long getMaxLifetime() {
		return maxLifetime;
	}

	public S3Cache(Log log) {
		regions.put("US", RegionFactory.US_EAST_1);
		harakiri = new Harakiri(this, log);
	}
}