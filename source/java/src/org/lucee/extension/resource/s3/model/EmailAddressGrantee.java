package org.lucee.extension.resource.s3.model;

/**
 * grantee identified by the email address of an account
 */
public class EmailAddressGrantee implements Grantee {

	private String emailAddress;

	public EmailAddressGrantee(String emailAddress) {
		this.emailAddress = emailAddress;
	}

	@Override
	public String getTypeIdentifier() {
		return "emailAddress";
	}

	@Override
	public String getIdentifier() {
		return emailAddress;
	}

	@Override
	public void setIdentifier(String id) {
		this.emailAddress = id;
	}

	@Override
	public boolean equals(Object obj) {
		return obj instanceof EmailAddressGrantee && emailAddress != null && emailAddress.equals(((EmailAddressGrantee) obj).emailAddress);
	}

	@Override
	public int hashCode() {
		return emailAddress == null ? 0 : emailAddress.hashCode();
	}

	@Override
	public String toString() {
		return emailAddress;
	}
}
