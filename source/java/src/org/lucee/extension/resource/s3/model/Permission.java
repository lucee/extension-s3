package org.lucee.extension.resource.s3.model;

/**
 * permission of a grant
 */
public enum Permission {

	FullControl("FULL_CONTROL", "x-amz-grant-full-control"),

	Read("READ", "x-amz-grant-read"),

	Write("WRITE", "x-amz-grant-write"),

	ReadAcp("READ_ACP", "x-amz-grant-read-acp"),

	WriteAcp("WRITE_ACP", "x-amz-grant-write-acp");

	private final String permissionString;
	private final String headerName;

	private Permission(String permissionString, String headerName) {
		this.permissionString = permissionString;
		this.headerName = headerName;
	}

	public String getHeaderName() {
		return headerName;
	}

	@Override
	public String toString() {
		return permissionString;
	}

	public static Permission parsePermission(String str) {
		for (Permission p: Permission.values()) {
			if (p.permissionString.equals(str)) return p;
		}
		return null;
	}
}
