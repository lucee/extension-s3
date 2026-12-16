package org.lucee.extension.resource.s3.info;

import java.util.Date;

import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.S3Exception;

import software.amazon.awssdk.services.s3.model.Bucket;
import software.amazon.awssdk.services.s3.model.Owner;

import lucee.commons.io.log.Log;
import lucee.runtime.type.Array;
import lucee.runtime.type.Struct;

public class S3BucketWrapper extends S3InfoSupport {

	private Bucket bucket;
	private Owner owner;
	private long cachedAt;

	public S3BucketWrapper(S3 s3, Bucket bucket, Owner owner, long cachedAt, Log log) {
		super(s3, log);
		this.owner = owner;
		this.bucket = bucket;
		this.cachedAt = cachedAt;
	}

	@Override
	public long getSize() {
		return 0;
	}

	@Override
	public long getLastModified() {
		return bucket.creationDate().toEpochMilli();
	}

	@Override
	public boolean exists() {
		return true;
	}

	@Override
	public boolean isDirectory() {
		return true;
	}

	@Override
	public boolean isFile() {
		return false;
	}

	@Override
	public String getObjectName() {
		return null;
	}

	@Override
	public String getBucketName() {
		return bucket.name();
	}

	@Override
	public boolean isBucket() {
		return true;
	}

	@Override
	public long cachedAt() {
		return cachedAt;
	}

	public Bucket getBucket() {
		return bucket;
	}

	@Override
	public String getName() {
		return getBucketName();
	}

	@Override
	public Owner getOwner() {
		return owner;
	}

	@Override
	public boolean isVirtual() {
		return false;
	}

	@Override
	public String toString() {

		return bucket + ":" + cachedAt;
	}

	@Override
	public Struct getMetaData() throws S3Exception {
		Struct data = super.getMetaData();

		Array acl = s3.getAccessControlListRaw(getBucketName(), null);
		if (acl != null) data.setEL("acl", acl);

		data.setEL("creationDate", bucket.creationDate() == null ? null : Date.from(bucket.creationDate()));
		return data;
	}

}
