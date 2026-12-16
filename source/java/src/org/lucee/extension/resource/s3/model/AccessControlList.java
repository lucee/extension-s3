package org.lucee.extension.resource.s3.model;

import java.util.ArrayList;
import java.util.List;

/**
 * access control list of a bucket or an object
 */
public class AccessControlList {

	private final List<Grant> grants = new ArrayList<Grant>();
	private Owner owner;

	public Owner getOwner() {
		return owner;
	}

	public void setOwner(Owner owner) {
		this.owner = owner;
	}

	public void grantPermission(Grantee grantee, Permission permission) {
		grants.add(new Grant(grantee, permission));
	}

	public void grantAllPermissions(Grant... grantsVarArg) {
		for (Grant g: grantsVarArg) {
			grantPermission(g.getGrantee(), g.getPermission());
		}
	}

	public void revokeAllPermissions(Grantee grantee) {
		List<Grant> remove = new ArrayList<Grant>();
		for (Grant g: grants) {
			if (g.getGrantee().equals(grantee)) remove.add(g);
		}
		grants.removeAll(remove);
	}

	public List<Grant> getGrantsAsList() {
		return grants;
	}

	@Override
	public String toString() {
		return "AccessControlList [owner=" + owner + ", grants=" + grants + "]";
	}
}
