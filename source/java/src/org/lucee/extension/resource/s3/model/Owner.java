package org.lucee.extension.resource.s3.model;

/**
 * owner of a bucket or an object
 */
public class Owner {

	private String id;
	private String displayName;

	public Owner() {
	}

	public Owner(String id, String displayName) {
		this.id = id;
		this.displayName = displayName;
	}

	public String getId() {
		return id;
	}

	public void setId(String id) {
		this.id = id;
	}

	public String getDisplayName() {
		return displayName;
	}

	public void setDisplayName(String displayName) {
		this.displayName = displayName;
	}

	@Override
	public String toString() {
		return "S3Owner [name=" + getDisplayName() + ",id=" + getId() + "]";
	}

	@Override
	public boolean equals(Object obj) {
		if (!(obj instanceof Owner)) return false;
		Owner o = (Owner) obj;
		return eq(id, o.id) && eq(displayName, o.displayName);
	}

	private static boolean eq(String a, String b) {
		return a == null ? b == null : a.equals(b);
	}

	@Override
	public int hashCode() {
		return id == null ? 0 : id.hashCode();
	}
}
