package org.lucee.extension.resource.s3.model;

import java.util.ArrayList;
import java.util.List;

/**
 * multi object delete (up to 1000 keys)
 */
public class DeleteObjectsRequest {

	private String bucketName;
	private final List<KeyVersion> keys = new ArrayList<KeyVersion>();
	private boolean quiet;

	public DeleteObjectsRequest(String bucketName) {
		this.bucketName = bucketName;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public DeleteObjectsRequest withBucketName(String bucketName) {
		this.bucketName = bucketName;
		return this;
	}

	public List<KeyVersion> getKeys() {
		return keys;
	}

	public void setKeys(List<KeyVersion> keys) {
		this.keys.clear();
		if (keys != null) this.keys.addAll(keys);
	}

	public DeleteObjectsRequest withKeys(List<KeyVersion> keys) {
		setKeys(keys);
		return this;
	}

	public DeleteObjectsRequest withKeys(KeyVersion... keys) {
		this.keys.clear();
		if (keys != null) for (KeyVersion kv: keys) this.keys.add(kv);
		return this;
	}

	public DeleteObjectsRequest withKeys(String... keys) {
		this.keys.clear();
		if (keys != null) for (String k: keys) this.keys.add(new KeyVersion(k));
		return this;
	}

	public boolean getQuiet() {
		return quiet;
	}

	public void setQuiet(boolean quiet) {
		this.quiet = quiet;
	}

	public DeleteObjectsRequest withQuiet(boolean quiet) {
		this.quiet = quiet;
		return this;
	}

	public static class KeyVersion {
		private final String key;
		private final String version;

		public KeyVersion(String key) {
			this(key, null);
		}

		public KeyVersion(String key, String version) {
			this.key = key;
			this.version = version;
		}

		public String getKey() {
			return key;
		}

		public String getVersion() {
			return version;
		}
	}
}
