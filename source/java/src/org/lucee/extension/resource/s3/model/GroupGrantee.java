package org.lucee.extension.resource.s3.model;

/**
 * the predefined groups S3 knows
 */
public enum GroupGrantee implements Grantee {

	AllUsers("http://acs.amazonaws.com/groups/global/AllUsers"),

	AuthenticatedUsers("http://acs.amazonaws.com/groups/global/AuthenticatedUsers"),

	LogDelivery("http://acs.amazonaws.com/groups/s3/LogDelivery");

	private final String groupUri;

	private GroupGrantee(String groupUri) {
		this.groupUri = groupUri;
	}

	@Override
	public String getTypeIdentifier() {
		return "uri";
	}

	@Override
	public String getIdentifier() {
		return groupUri;
	}

	@Override
	public void setIdentifier(String id) {
		throw new UnsupportedOperationException("Group grantees have preset identifiers that cannot be modified.");
	}

	@Override
	public String toString() {
		return "GroupGrantee [" + groupUri + "]";
	}

	public static GroupGrantee parseGroupGrantee(String groupUri) {
		for (GroupGrantee gg: GroupGrantee.values()) {
			if (gg.groupUri.equals(groupUri)) return gg;
		}
		return null;
	}
}
