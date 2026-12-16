package org.lucee.extension.resource.s3.model;

/**
 * one entry of an access control list
 */
public class Grant {

	private Grantee grantee;
	private Permission permission;

	public Grant(Grantee grantee, Permission permission) {
		this.grantee = grantee;
		this.permission = permission;
	}

	public Grantee getGrantee() {
		return grantee;
	}

	public Permission getPermission() {
		return permission;
	}

	@Override
	public boolean equals(Object obj) {
		if (!(obj instanceof Grant)) return false;
		Grant g = (Grant) obj;
		return (grantee == null ? g.grantee == null : grantee.equals(g.grantee)) && permission == g.permission;
	}

	@Override
	public int hashCode() {
		return (grantee == null ? 0 : grantee.hashCode()) * 31 + (permission == null ? 0 : permission.hashCode());
	}

	@Override
	public String toString() {
		return "Grant [grantee=" + grantee + ", permission=" + permission + "]";
	}
}
