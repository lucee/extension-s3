/**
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
 */
package org.lucee.extension.resource.s3;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import org.lucee.extension.resource.ResourceSupport;
import org.lucee.extension.resource.s3.info.S3Info;


import lucee.commons.io.res.Resource;
import lucee.commons.io.res.ResourceProvider;
import lucee.commons.io.res.filter.ResourceFilter;
import lucee.commons.io.res.filter.ResourceNameFilter;
import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.loader.util.Util;
import lucee.runtime.exp.PageException;
import lucee.runtime.type.Array;
import lucee.runtime.type.Struct;

public class S3Resource extends ResourceSupport {

	private static final long serialVersionUID = 2265457088552587701L;

	private static final long FUTURE = 50000000000000L;

	private final S3ResourceProvider provider;
	private final String bucketName;
	private String objectName;
	private final S3 s3;
	private final S3Properties props;
	long infoLastAccessw = 0;
	private String location = null;
	private Object acl;// ="public-read";

	S3Resource(CFMLEngine engine, S3 s3, S3Properties props, String location, S3ResourceProvider provider, String buckedName, String objectName) {
		super(engine);
		this.s3 = s3;
		this.props = props;
		this.provider = provider;
		this.bucketName = buckedName;
		this.objectName = objectName;
		this.location = S3.improveLocation(location);
		this.acl = props.getACL();
	}

	S3Resource(CFMLEngine engine, S3 s3, S3Properties props, String location, S3ResourceProvider provider, String path) {
		super(engine);
		this.s3 = s3;
		this.props = props;
		this.provider = provider;
		this.acl = props.getACL();
		this.location = location;
		String[] bo = toBO(path);
		this.bucketName = bo[0];
		this.objectName = bo[1];
	}

	public String removeSecret(String msg) {
		return S3Util.removeSecret(s3, msg);
	}

	public static String[] toBO(String path) {
		CFMLEngine engine = CFMLEngineFactory.getInstance();
		if (path.equals("/") || engine.getStringUtil().isEmpty(path, true)) {
			return new String[] { null, "" };
		}

		path = engine.getResourceUtil().translatePath(path, true, false);
		String[] arr = null;
		try {
			arr = engine.getListUtil().toStringArray(engine.getListUtil().toArrayRemoveEmpty(path, "/"));
		}
		catch (PageException e) {
			// that should never happen, because we have string as base!!!
		}
		String bucketName = arr[0];
		String objectName = null;
		for (int i = 1; i < arr.length; i++) {
			if (Util.isEmpty(objectName)) objectName = arr[i];
			else objectName += "/" + arr[i];
		}
		if (objectName == null) objectName = "";
		return new String[] { bucketName, objectName };
	}

	@Override
	public void createDirectory(boolean createParentWhenNotExists) throws IOException {
		if (isRoot()) throw new S3Exception("You cannot manipulate the root of the S3 Service!");

		engine.getResourceUtil().checkCreateDirectoryOK(this, createParentWhenNotExists);

		try {
			provider.lock(this);
			if (isBucket()) {
				s3.createDirectory(bucketName, acl, location);
			}
			else s3.createDirectory(bucketName, objectName + "/", acl, location);
		}
		catch (IOException ioe) {
			throw ioe;
		}
		finally {
			provider.unlock(this);
		}
	}

	@Override
	public void createFile(boolean createParentWhenNotExists) throws IOException {
		if (isRoot()) throw new S3Exception("You cannot manipulate the root of the S3 Service!");

		engine.getResourceUtil().checkCreateFileOK(this, createParentWhenNotExists);
		if (isBucket()) throw new IOException("Can't create file [" + getPath() + "], on this level (Bucket Level) you can only create directories");
		try {
			provider.lock(this);
			s3.createFile(bucketName, objectName, acl, location);
		}
		finally {
			provider.unlock(this);
		}
	}

	@Override
	public InputStream getInputStream() throws IOException {
		provider.read(this);
		return engine.getIOUtil().toBufferedInputStream(s3.getInputStream(bucketName, objectName));
	}

	@Override
	public int getMode() {
		return 777;
	}

	@Override
	public String getName() {
		if (isRoot()) return "";
		if (isBucket()) return bucketName;
		return objectName.substring(objectName.lastIndexOf('/') + 1);
	}

	@Override
	public boolean isAbsolute() {
		return true;
	}

	@Override
	public String getPath() {
		String ip = getInnerPath();
		if (ip.length() == 1 && ip.charAt(0) == '/') return getPrefix();
		return getPrefix().concat(ip);
	}

	private String getPrefix() {

		String aki = s3.getAccessKeyId();
		String sak = s3.getSecretAccessKey();

		StringBuilder sb = new StringBuilder(provider.getScheme()).append("://");
		boolean doHost = props.getCustomHost() && !s3.getHost().equals(S3.DEFAULT_HOST) && s3.getHost().length() > 0;
		boolean hasAt = false;
		if (props.getCustomCredentials() && !engine.getStringUtil().isEmpty(aki)) {
			sb.append(aki);
			if (!engine.getStringUtil().isEmpty(sak)) {
				sb.append(":").append(sak);
				if (!Util.isEmpty(location)) {
					sb.append(":").append(S3.improveLocation(location));
				}
			}
			sb.append('@');
			hasAt = true;
		}
		else if (!Util.isEmpty(props.getMapping())) {
			sb.append(props.getMapping()).append('@');
			hasAt = true;
		}

		if (doHost) {
			if (!hasAt) sb.append('@');
			sb.append(s3.getHost());
		}

		return sb.toString();
	}

	@Override
	public String getParent() {
		if (isRoot()) return null;
		return getPrefix().concat(getInnerParent());
	}

	private String getInnerPath() {
		if (isRoot()) return "/";
		return engine.getResourceUtil().translatePath(bucketName + "/" + objectName, true, false);
	}

	private String getInnerParent() {
		if (isRoot()) return null;
		if (Util.isEmpty(objectName)) return "/";
		if (objectName.indexOf('/') == -1) return "/" + bucketName;
		String tmp = objectName.substring(0, objectName.lastIndexOf('/'));
		return engine.getResourceUtil().translatePath(bucketName + "/" + tmp, true, false);
	}

	@Override
	public Resource getParentResource() {
		if (isRoot()) return null;
		return S3ResourceFactory.INSTANCE.create(engine, s3, props, isBucket() ? null : location, provider, getInnerParent());// MUST direkter machen
	}

	public S3Resource getBucket() {
		if (isRoot()) return null;
		return S3ResourceFactory.INSTANCE.create(engine, s3, props, isBucket() ? null : location, provider, "/" + bucketName);
	}

	public boolean isRoot() {
		return bucketName == null;
	}

	public boolean isBucket() {
		return bucketName != null && Util.isEmpty(objectName);
	}

	@Override
	public String toString() {
		return getPath();
	}

	@Override
	public OutputStream getOutputStream(boolean append) throws IOException {

		if (isBucket()) throw new IOException("Bucket is mandatory when writing a file to S3  [" + getPath() + "]");
		if (isDirectory()) throw new IOException("Can't write to file [" + getPath() + "], as it's an existing directory.");

		if (!isRoot() && !isBucket()) {
			S3Resource bucket = getBucket();
			if (bucket != null) {
				if (!bucket.exists()) throw new IOException("Can't write file [" + getPath() + "], as bucket [" + bucket.getPath() + "] doesn't exist or cannot be accessed");
			}
		}

		try {
			/*
			 * byte[] barr = null; if (append) { InputStream is = null; OutputStream os = null; try {
			 * ByteArrayOutputStream baos = new ByteArrayOutputStream(); os = baos; engine.getIOUtil().copy(is =
			 * getInputStream(), baos, false, false); barr = baos.toByteArray(); } finally { Util.closeEL(is);
			 * Util.closeEL(os); } }
			 */

			S3ResourceOutputStream os = new S3ResourceOutputStream(s3, bucketName, objectName, getInnerPath(), acl, location);
			// LDEV-6865: appending to a file that does not exist just creates it
			if (append && exists()) {
				engine.getIOUtil().copy(getInputStream(), os, true, false);
			}
			return os;
		}
		catch (IOException e) {
			throw e;
		}
	}

	@Override
	public Resource getRealResource(String realpath) {
		realpath = engine.getResourceUtil().merge(getInnerPath(), realpath);
		if (realpath.startsWith("../")) return null;
		return S3ResourceFactory.INSTANCE.create(engine, s3, props, location, provider, realpath);
	}

	@Override
	public ResourceProvider getResourceProvider() {
		return provider;
	}

	@Override
	public boolean isDirectory() {
		if (isRoot()) return true;
		try {
			if (isBucket()) return s3.exists(bucketName);
			else return s3.isDirectory(bucketName, objectName + "/");
		}
		catch (IOException ioe) {
			CFMLEngine e = CFMLEngineFactory.getInstance();
			throw e.getCastUtil().toPageRuntimeException(ioe);
		}
	}

	@Override
	public boolean isFile() {
		if (isRoot()) return false;
		try {
			if (isBucket()) return false;
			else return s3.isFile(bucketName, objectName);
		}
		catch (IOException ioe) {
			CFMLEngine e = CFMLEngineFactory.getInstance();
			throw e.getCastUtil().toPageRuntimeException(ioe);
		}
	}

	@Override
	public boolean exists() {
		if (isRoot()) return true;
		try {
			if (isBucket()) return s3.exists(bucketName);
			else return s3.exists(bucketName, objectName);
		}
		catch (IOException ioe) {
			CFMLEngine e = CFMLEngineFactory.getInstance();
			throw e.getCastUtil().toPageRuntimeException(ioe);
		}
	}

	@Override
	public boolean isReadable() {
		return exists();
	}

	@Override
	public boolean isWriteable() {
		return exists();
	}

	@Override
	public long lastModified() {
		if (isRoot()) return 0;
		S3Info info = getInfo();
		if (info == null) return 0;
		return info.getLastModified();
	}

	@Override
	public long length() {
		if (isRoot()) return 0;
		S3Info info = getInfo();
		if (info == null) return 0;
		return info.getSize();
	}

	private S3Info getInfo() {
		try {
			S3Info info;
			if (isBucket()) info = s3.get(bucketName);
			else info = s3.get(bucketName, objectName + "/");
			return info;
		}
		catch (IOException ioe) {
			CFMLEngine e = CFMLEngineFactory.getInstance();
			throw e.getCastUtil().toPageRuntimeException(ioe);
		}
	}

	@Override
	public Resource[] listResources(ResourceNameFilter nameFilter, ResourceFilter filter) {
		S3Resource[] children = null;
		S3ResourceS3InfoListener listener = null;
		// long timeout=System.currentTimeMillis()+provider.getCache();
		try {
			boolean buckets = false;
			if (isRoot()) {
				buckets = true;
				List<S3Info> list = s3.list(false, false);
				if (list != null) {
					Iterator<S3Info> it = list.iterator();
					List<S3Resource> kids = new ArrayList<S3Resource>(list.size());
					S3Info si;
					while (it.hasNext()) {
						si = it.next();
						// the bucket name on S3 can differ from the one used in the path (bucket suffix)
						String name = s3.toLogicalBucket(si.getBucketName());
						if (name == null) continue;
						kids.add(S3ResourceFactory.INSTANCE.create(engine, s3, props, location, provider, name, ""));
					}
					children = kids.toArray(new S3Resource[kids.size()]);
				}
			}
			else if (isDirectory()) {
				listener = new S3ResourceS3InfoListener(provider, s3, props, location, nameFilter, filter);
				if (isBucket()) {
					s3.list(bucketName, "", false, true, true, false, listener);
				}
				else {
					s3.list(bucketName, objectName + "/", false, true, true, false, listener);
				}
				children = listener.getRecords();
			}
		}
		catch (S3Exception e) {
			throw CFMLEngineFactory.getInstance().getCastUtil().toPageRuntimeException(e);
		}
		return children;
	}

	@Override
	public void remove(boolean force) throws IOException {
		if (isRoot()) throw new IOException("Can not remove root of S3 Service");

		engine.getResourceUtil().checkRemoveOK(this);
		if (isBucket()) {
			s3.delete(bucketName, force);
		}
		else {
			s3.delete(bucketName, isDirectory() ? objectName + "/" : objectName, force);
		}
	}

	@Override
	public boolean setLastModified(long time) {
		// s3.releaseCache(getInnerPath());
		// TODO
		return false;
	}

	@Override
	public void setMode(int mode) throws IOException {
		// s3.releaseCache(getInnerPath());
		// TODO

	}

	@Override
	public boolean setReadable(boolean readable) {
		// s3.releaseCache(getInnerPath());
		// TODO
		return false;
	}

	@Override
	public boolean setWritable(boolean writable) {
		// s3.releaseCache(getInnerPath());
		// TODO
		return false;
	}

	public Array getAccessControlList() {
		try {
			try {
				S3.checkDirectoryBucketACL(bucketName, ""); // LDEV-7166
			}
			catch (S3Exception e) {
				throw engine.getCastUtil().toPageRuntimeException(e);
			}
			return s3.getAccessControlList(bucketName, getObjectName());
		}
		catch (Exception e) {
			throw engine.getCastUtil().toPageRuntimeException(e);
		}
	}

	public void setAccessControlList(Object objAcl) {
		try {
			s3.setAccessControlList(null, bucketName, getObjectName(), objAcl);
		}
		catch (Exception e) {
			throw engine.getCastUtil().toPageRuntimeException(e);
		}
	}

	public void addAccessControlList(Object objAcl) {
		try {
			s3.addAccessControlList(bucketName, getObjectName(), objAcl);
		}
		catch (Exception e) {
			throw engine.getCastUtil().toPageRuntimeException(e);
		}
	}

	public Struct getMetaData() {
		try {
			return s3.getMetaData(bucketName, getObjectName());
		}
		catch (Exception e) {
			throw engine.getCastUtil().toPageRuntimeException(e);
		}
	}

	public void setMetaData(Struct metaData) {
		try {
			s3.setMetaData(bucketName, getObjectName(), metaData);
		}
		catch (Exception e) {
			throw engine.getCastUtil().toPageRuntimeException(e);
		}
	}

	public String getBucketName() {
		return bucketName;
	}

	public String getObjectName() {
		if (!engine.getStringUtil().isEmpty(objectName) && isDirectory()) {
			return objectName + "/";
		}
		return objectName;
	}

	public void setACL(String acl) {
		this.acl = S3.toACL(acl, null);
	}

	public void setLocation(String location) {
		this.location = S3.improveLocation(location);
	}

	public void setStorage(String storage) { // to not delete, exist because the core maybe call this with reflection
		setLocation(storage);
	}

	@Override
	public void copyFrom(Resource res, boolean append) throws IOException {
		copy(res, this, append);
	}

	@Override
	public void copyTo(Resource res, boolean append) throws IOException {
		copy(this, res, append);
	}

	/**
	 * same account and the same bucket name handling (bucket suffix), only then source and target can
	 * be handled in one request on the S3 side
	 */
	private static boolean sameContainer(S3 a, S3 b) {
		return S3Util.sameCredentials(a.getAccessKeyId(), a.getSecretAccessKey(), b.getAccessKeyId(), b.getSecretAccessKey())
				&& a.getBucketSuffix().toCacheKey().equals(b.getBucketSuffix().toCacheKey());
	}

	private void copy(Resource from, Resource to, boolean append) throws IOException {
		if (from instanceof S3Resource && to instanceof S3Resource) {
			S3Resource f = (S3Resource) from;
			S3Resource t = (S3Resource) to;
			// whe have the same container
			if (sameContainer(f.s3, t.s3)) {
				s3.copyObject(f.bucketName, f.objectName, t.bucketName, t.objectName, toACL(t.acl), t.location);
				return;
			}

		}
		// LDEV-7161: a large object copied to a local file is downloaded in parallel parts with the transfer manager
		if (!append && from instanceof S3Resource && !(to instanceof S3Resource) && isLocalFile(to) && !to.isDirectory()) {
			S3Resource f = (S3Resource) from;
			if (f.isFile() && f.s3.downloadToFile(f.bucketName, f.objectName, new java.io.File(to.getAbsolutePath()))) return;
		}
		super.copyTo(to, append);
	}

	/**
	 * the target as S3 resource, if it can be handled together with this resource as a whole directory
	 * on the S3 side, otherwise null. This is the case when it is a directory (or does not exist yet)
	 * below a bucket, the same account is used and the two directories do not overlap.
	 */
	private S3Resource getDirectoryTarget(Resource target) {
		if (!(target instanceof S3Resource)) return null;
		S3Resource t = (S3Resource) target;
		if (isRoot() || isBucket() || t.isRoot() || t.isBucket()) return null;
		if (!sameContainer(s3, t.s3)) return null;
		if (bucketName.equals(t.bucketName)) {
			String src = objectName + "/";
			String trg = t.objectName + "/";
			if (src.startsWith(trg) || trg.startsWith(src)) return null;
		}
		if (!isDirectory() || t.isFile()) return null;
		return t;
	}

	/**
	 * copy this directory with all its content to the target using a minimum of requests, returns false
	 * if the case is not supported (nothing is done then)
	 */
	boolean copyDirectoryTo(Resource target, ResourceFilter filter) throws IOException {
		if (filter != null) return false; // a filter has to be applied per object, so we let the default do that
		S3Resource t = getDirectoryTarget(target);
		if (t == null) return false;
		s3.copyDirectory(bucketName, objectName, t.bucketName, t.objectName, toACL(t.acl), t.location);
		return true;
	}

	/**
	 * move this directory with all its content to the target using a minimum of requests, returns false
	 * if the case is not supported (nothing is done then)
	 */
	boolean moveDirectoryTo(Resource target) throws IOException {
		S3Resource t = getDirectoryTarget(target);
		if (t == null) return false;
		s3.moveDirectory(bucketName, objectName, t.bucketName, t.objectName, toACL(t.acl), t.location);
		return true;
	}

	@Override
	public void moveFile(Resource src, Resource trg) throws IOException {
		if (src instanceof S3Resource && trg instanceof S3Resource) {

			S3Resource s3Src = (S3Resource) src;
			S3Resource s3Trg = (S3Resource) trg;
			// we have the same container
			if (sameContainer(s3Src.s3, s3Trg.s3)) {
				s3.moveObject(s3Src.bucketName, s3Src.objectName, s3Trg.bucketName, s3Trg.objectName, toACL(s3Trg.acl), s3Trg.location);
				return;
			}
		}

		if (!trg.exists()) trg.createFile(false);
		Util.copy(src, trg);
		src.remove(false);
	}

	private String toACL(Object oACL) throws S3Exception {
		if (oACL == null) return null;
		String sACL = CFMLEngineFactory.getInstance().getCastUtil().toString(oACL, null);
		if (Util.isEmpty(sACL, true)) return null;

		return S3.toACL(sACL.trim());
	}

	/** true for a resource of the local file system */
	private static boolean isLocalFile(Resource res) {
		try {
			return "file".equalsIgnoreCase(res.getResourceProvider().getScheme());
		}
		catch (RuntimeException e) {
			return false;
		}
	}
}
