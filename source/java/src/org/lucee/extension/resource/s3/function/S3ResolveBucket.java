package org.lucee.extension.resource.s3.function;

import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.S3BucketSuffix;
import org.lucee.extension.resource.s3.S3Properties;
import org.lucee.extension.resource.s3.S3Util;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.loader.util.Util;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.type.Struct;
import lucee.runtime.util.Cast;

/**
 * LDEV-7147: the bucket name and the region the extension uses for a bucket name used in the code
 * (bucket name prefix / suffix per region). Sends no request.
 */
public class S3ResolveBucket extends S3Function {

	private static final long serialVersionUID = 4120873064511325617L;

	@Override
	public Object invoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length < 1 || args.length > 5) throw eng.getExceptionUtil().createFunctionException(pc, "S3ResolveBucket", 1, 5, args.length);

		String bucketNameOrPath = cast.toString(args[0]);
		String location = args.length > 1 && !isEmpty(args[1]) ? cast.toString(args[1]).trim() : null;
		String accessKeyId = args.length > 2 && args[2] != null ? cast.toString(args[2]) : null;
		String secretAccessKey = args.length > 3 && args[3] != null ? cast.toString(args[3]) : null;
		String host = args.length > 4 && args[4] != null ? cast.toString(args[4]) : null;

		try {
			PropsAndEndpoint pae = extractFromPath(eng, bucketNameOrPath, null, accessKeyId, secretAccessKey, host);
			// the instance only selects the configuration, creating it sends no request
			S3Properties props = pae.props != null ? pae.props : toS3Properties(pc, accessKeyId, secretAccessKey, host);
			S3 s3 = S3.getInstance(props, toTimeout(0), pc.getConfig());

			String bucket = S3.improveBucketName(pae.bucketName);
			S3BucketSuffix bs = s3.getBucketSuffix();
			// applies bucketMappingMissingRegion (ignore, warn or error) like every other function
			String remote = s3.toRemoteBucket(bucket, location);

			boolean active = !bs.isEmpty();
			String region = !Util.isEmpty(location, true) ? location.toLowerCase() : (active ? bs.getRegion() : configuredRegion(props));
			String prefix = null, suffix = null;
			boolean excluded = false;
			if (active) {
				excluded = bs.isExcluded(bucket) || bs.isExcludedFromPrefix(bucket);
				if (region != null) {
					prefix = bs.isExcludedFromPrefix(bucket) ? null : bs.getPrefix(region);
					suffix = bs.isExcluded(bucket) ? null : bs.getSuffix(region);
				}
			}

			Struct sct = eng.getCreationUtil().createStruct();
			sct.set("bucket", bucket);
			sct.set("remoteBucket", remote);
			sct.set("region", region == null ? "" : region);
			sct.set("prefix", prefix == null ? "" : prefix);
			sct.set("suffix", suffix == null ? "" : suffix);
			sct.set("mapped", !remote.equals(bucket));
			sct.set("excluded", excluded);
			sct.set("mappingActive", active);
			sct.set("regionMissing", bs.isRegionMissing(bucket, location));
			return sct;
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
	}

	/** the configured region when no mapping is active, the same places the mapping uses */
	private static String configuredRegion(S3Properties props) {
		String region = props == null ? null : props.getDefaultLocation();
		if (Util.isEmpty(region, true)) region = S3Util.getSystemPropOrEnvVar("lucee.s3.location", null);
		if (Util.isEmpty(region, true)) region = S3Util.getSystemPropOrEnvVar("lucee.s3.defaultLocation", null);
		if (Util.isEmpty(region, true)) region = S3Util.getSystemPropOrEnvVar("lucee.s3.region", null);
		return Util.isEmpty(region, true) ? null : region.trim().toLowerCase();
	}
}
