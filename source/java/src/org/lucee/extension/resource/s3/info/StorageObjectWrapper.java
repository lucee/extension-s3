/**
 *
 * Copyright (c) 2015, Lucee Assosication Switzerland
 *
 * This library is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License as published by the Free Software Foundation; either 
 * version 2.1 of the License, or (at your option) any later version.
 * 
 * This library is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * Lesser General Public License for more details.
 * 
 * You should have received a copy of the GNU Lesser General Public 
 * License along with this library.  If not, see <http://www.gnu.org/licenses/>.
 * 
 **/
package org.lucee.extension.resource.s3.info;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;

import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.S3Exception;

import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.Owner;
import software.amazon.awssdk.services.s3.model.S3Object;

import lucee.commons.io.log.Log;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.loader.util.Util;
import lucee.runtime.type.Array;
import lucee.runtime.type.Struct;
import lucee.runtime.util.Cast;

public final class StorageObjectWrapper extends S3InfoSupport {

	private final String bucketName;
	private final S3Object so;
	private long cachedAt;
	private Boolean isDirectory;
	private String contentType;

	public StorageObjectWrapper(S3 s3, String bucketName, S3Object so, long cachedAt, Log log) {
		super(s3, log);
		this.bucketName = bucketName;
		this.so = so;
		this.cachedAt = cachedAt;
	}

	/**
	 * @return the bucketName
	 */
	@Override
	public String getBucketName() {
		return bucketName;
	}

	/**
	 * @return the key
	 */
	public String getKey() {
		return so.key();
	}

	/**
	 * @return the key
	 */
	@Override
	public String getName() {
		return getObjectName();
	}

	/**
	 * @return the lastModified
	 */
	@Override
	public long getLastModified() {
		if (lastModified != null) return lastModified.longValue();
		return so.lastModified() == null ? 0 : so.lastModified().toEpochMilli();
	}

	/**
	 * @return the eTag
	 */
	public String getETag() {
		return S3.removeQuotes(so.eTag());
	}

	/**
	 * @return the size
	 */
	@Override
	public long getSize() {
		return so.size() == null ? 0 : so.size().longValue();
	}

	/**
	 * @return the storageClass
	 */
	public String getStorageClass() {
		return so.storageClassAsString();
	}

	/**
	 * @return the ownerIdKey
	 */
	public String getOwnerId() {
		Owner owner = so.owner();
		return owner == null ? null : owner.id();
	}

	/**
	 * @return the ownerDisplayName
	 */
	public String getOwnerDisplayName() {
		Owner owner = so.owner();
		return owner == null ? null : owner.displayName();
	}

	public URL getLink(int secondsValid) throws InvalidKeyException, NoSuchAlgorithmException, IOException {
		return s3.urlRaw(bucketName, so.key(), secondsValid * 1000);
	}

	public InputStream getInputStream() throws S3Exception {
		return s3.getInputStreamRaw(bucketName, so.key());
	}

	@Override
	public String toString() {
		return "eTag:" + getETag() + ";key:" + getKey() + ";ownerDisplayName:" + getOwnerDisplayName() + ";ownerIdKey:" + getOwnerId() + ";size:" + getSize() + ";storageClass:"
				+ getStorageClass() + ";";
	}

	@Override
	public boolean exists() {
		return true;
	}

	@Override
	public boolean isFile() {
		return !isDirectory();
	}

	@Override
	public boolean isDirectory() {
		if (isDirectory != null) return isDirectory.booleanValue();
		if (getSize() > 0) return isDirectory = false;
		if (so.key().endsWith("/")) return isDirectory = true;
		return isDirectory = "application/x-directory".equalsIgnoreCase(getContentType());
	}

	@Override
	public String getObjectName() {
		return so.key();
	}

	@Override
	public boolean isBucket() {
		return false;
	}

	@Override
	public long cachedAt() {
		return cachedAt;
	}

	/**
	 * changes the last modified date of this (cached) info, not of the object itself
	 */
	public void setLastModified(long time) {
		lastModified = Long.valueOf(time);
	}

	private Long lastModified;

	public S3Object getStorageObject() {
		return so;
	}

	@Override
	public Owner getOwner() {
		return so.owner();
	}

	@Override
	public boolean isVirtual() {
		return false;
	}

	public final String getContentType() {
		if (s3 == null) return null;
		if (contentType == null) {
			synchronized (S3.getToken("contentType:" + getBucketName() + ":" + getObjectName())) {
				if (contentType == null) {
					try {
						contentType = s3.getContentTypeRaw(getBucketName(), getObjectName());
					}
					catch (Exception e) {
						if (log != null) log.error("s3", e);
						else e.printStackTrace();
					}
				}
			}
		}
		return contentType;
	}

	@Override
	public Struct getMetaData() throws S3Exception {
		Struct data = super.getMetaData();

		HeadObjectResponse omd = s3.getObjectMetadataRaw(getBucketName(), getObjectName());

		// flat keys (raw headers, typed headers, user metadata)
		MetaDataStructs.addFlat(data, omd);

		Array acl = s3.getAccessControlListRaw(getBucketName(), getObjectName());
		if (acl != null) data.setEL("acl", acl);
		if (omd.versionId() != null) data.setEL("versionId", omd.versionId());

		// the same information with the original names, see LDEV-6840
		data.setEL("metadata", MetaDataStructs.toMetadata(omd));
		data.setEL("headers", MetaDataStructs.toHeaders(omd));
		return data;
	}

}