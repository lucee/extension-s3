package org.lucee.extension.resource.s3.model;

/**
 * grantee identified by the canonical id of an account
 */
public class CanonicalGrantee implements Grantee {

	private String id;
	private String displayName;

	public CanonicalGrantee(String identifier) {
		this.id = identifier;
	}

	@Override
	public String getTypeIdentifier() {
		return "id";
	}

	@Override
	public String getIdentifier() {
		return id;
	}

	@Override
	public void setIdentifier(String id) {
		this.id = id;
	}

	public String getDisplayName() {
		return displayName;
	}

	public void setDisplayName(String displayName) {
		this.displayName = displayName;
	}

	@Override
	public boolean equals(Object obj) {
		return obj instanceof CanonicalGrantee && id != null && id.equals(((CanonicalGrantee) obj).id);
	}

	@Override
	public int hashCode() {
		return id == null ? 0 : id.hashCode();
	}

	@Override
	public String toString() {
		return "CanonicalGrantee [id=" + id + (displayName == null ? "" : ", displayName=" + displayName) + "]";
	}
}
