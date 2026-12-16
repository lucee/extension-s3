package org.lucee.extension.resource.s3.model;

import java.util.Date;

/**
 * a bucket as returned by the bucket listing
 */
public class Bucket {

	private String name;
	private Owner owner;
	private Date creationDate;

	public Bucket() {
	}

	public Bucket(String name) {
		this.name = name;
	}

	public String getName() {
		return name;
	}

	public void setName(String name) {
		this.name = name;
	}

	public Owner getOwner() {
		return owner;
	}

	public void setOwner(Owner owner) {
		this.owner = owner;
	}

	public Date getCreationDate() {
		return creationDate;
	}

	public void setCreationDate(Date creationDate) {
		this.creationDate = creationDate;
	}

	@Override
	public String toString() {
		return "S3Bucket [name=" + getName() + ", creationDate=" + getCreationDate() + ", owner=" + getOwner() + "]";
	}
}
