package org.lucee.extension.resource.s3.region;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.lucee.extension.resource.s3.S3Exception;

import lucee.loader.util.Util;
import software.amazon.awssdk.regions.RegionMetadata;

public class RegionFactory {

	public static final Region US_EAST_1 = new Region("us-east-1");
	public static final Region US_EAST_2 = new Region("us-east-2");
	public static final Region ERROR = new Region("<error>");

	private static Map<String, Region> regions = new ConcurrentHashMap<>();

	static {
		regions.put(US_EAST_1.getName(), US_EAST_1);
		regions.put(US_EAST_2.getName(), US_EAST_2);
		Region rr;
		String id;
		for (software.amazon.awssdk.regions.Region r: software.amazon.awssdk.regions.Region.regions()) {
			id = r.id().toLowerCase();
			if (r.isGlobalRegion()) continue;
			rr = regions.get(id);
			if (rr == null) regions.put(id, rr = new Region(id));
			// the names the SDK v1 Regions enum accepted as well: US_EAST_1 and "US East (N. Virginia)"
			regions.putIfAbsent(id.replace('-', '_'), rr);
			RegionMetadata md = r.metadata();
			if (md != null && !Util.isEmpty(md.description(), true)) regions.putIfAbsent(md.description().toLowerCase(), rr);
		}
		Region gov = regions.get("us-gov-west-1");
		if (gov != null) regions.putIfAbsent("govcloud", gov);

		regions.put("us", US_EAST_1);
	}

	public static Region getInstance(String region) throws S3Exception {
		if (Util.isEmpty(region, true)) throw new S3Exception("no region defined");
		region = region.toLowerCase().trim();
		Region r = regions.get(region);
		if (r == null) {
			regions.put(region, r = new Region(region));
		}
		return r;
	}

	public static class Region {

		private String name;

		private Region(String name) {
			this.name = name;
		}

		public String getName() {
			return name;
		}

		@Override
		public String toString() {
			return name;
		}

	}
}
