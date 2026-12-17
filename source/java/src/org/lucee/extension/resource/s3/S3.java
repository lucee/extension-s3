package org.lucee.extension.resource.s3;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.UnknownHostException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.lucee.extension.resource.s3.info.MetaDataStructs;
import org.lucee.extension.resource.s3.info.NotExisting;
import org.lucee.extension.resource.s3.info.ParentObject;
import org.lucee.extension.resource.s3.info.S3BucketWrapper;
import org.lucee.extension.resource.s3.info.S3Info;
import org.lucee.extension.resource.s3.info.StorageObjectWrapper;
import org.lucee.extension.resource.s3.listener.ListListener;
import org.lucee.extension.resource.s3.listener.S3InfoListener;
import org.lucee.extension.resource.s3.region.RegionFactory;
import org.lucee.extension.resource.s3.region.RegionFactory.Region;
import org.lucee.extension.resource.s3.util.XMLUtil;


import static org.lucee.extension.resource.s3.AmazonS3Client.additionalDetails;
import static org.lucee.extension.resource.s3.AmazonS3Client.errorCode;
import static org.lucee.extension.resource.s3.AmazonS3Client.errorResponseXml;
import static org.lucee.extension.resource.s3.AmazonS3Client.legacyMessage;
import static org.lucee.extension.resource.s3.AmazonS3Client.errorMessage;
import static org.lucee.extension.resource.s3.AmazonS3Client.ovr;

import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.services.s3.model.ListBucketsResponse;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.services.s3.model.AccessControlPolicy;
import software.amazon.awssdk.services.s3.model.Bucket;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.DeleteMarkerEntry;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.Grant;
import software.amazon.awssdk.services.s3.model.Grantee;
import software.amazon.awssdk.services.s3.model.Permission;
import software.amazon.awssdk.services.s3.model.Type;
import java.util.TreeMap;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.ContentStreamProvider;
import software.amazon.awssdk.services.s3.model.ListMultipartUploadsRequest;
import software.amazon.awssdk.services.s3.model.ListMultipartUploadsResponse;
import software.amazon.awssdk.services.s3.model.MultipartUpload;
import software.amazon.awssdk.services.s3.model.ListPartsRequest;
import software.amazon.awssdk.services.s3.model.ListPartsResponse;
import software.amazon.awssdk.services.s3.model.Part;
import software.amazon.awssdk.services.s3.model.GetBucketAclResponse;
import software.amazon.awssdk.services.s3.model.GetObjectAclResponse;
import software.amazon.awssdk.services.s3.model.MetadataDirective;
import software.amazon.awssdk.services.s3.model.UploadPartCopyRequest;
import software.amazon.awssdk.services.s3.model.UploadPartCopyResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.S3Error;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;
import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.services.s3.model.Owner;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import lucee.commons.io.log.Log;
import lucee.commons.io.res.Resource;
import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.loader.util.Util;
import lucee.runtime.config.Config;
import lucee.runtime.exp.PageException;
import lucee.runtime.net.s3.Properties;
import lucee.runtime.type.Array;
import lucee.runtime.type.Collection.Key;
import lucee.runtime.type.Query;
import lucee.runtime.type.Struct;
import lucee.runtime.util.Cast;
import lucee.runtime.util.Creation;
import lucee.runtime.util.Strings;

public class S3 {
	/** maximum number of keys S3 accepts in one delete request */
	private static final int DELETE_BATCH_SIZE = 1000;
	// above this number of keys it is cheaper to clear the cache of the bucket than to clear it per key
	private static final int DELETE_FLUSH_KEYS_MAX = 100;

	private static final String USER_METADATA_PREFIX = "x-amz-meta-";

	private static final short CHECK_EXISTS = 1;
	private static final short CHECK_IS_DIR = 2;
	private static final short CHECK_IS_FILE = 4;

	public static final short URI_STYLE_VIRTUAL_HOST = 1;
	public static final short URI_STYLE_PATH = 2;
	public static final short URI_STYLE_S3 = 4;
	public static final short URI_STYLE_ARN = 8;
	private static long maxSize = 100 * 1024 * 1024;

	static {
		XMLUtil.validateDocumentBuilderFactory();
	}

	public static final String DEFAULT_HOST = "s3.amazonaws.com";
	public static final long DEFAULT_LIVE_TIMEOUT = 600000L;
	public static final String GOOGLE = ".googleapis.com";
	public static final String WASABI = ".wasabisys.com";
	public static final String AWS = ".amazonaws.com";
	public static final String BACKBLAZE = ".backblazeb2.com";
	public static final String DREAM_IO = ".dream.io";

	public static final String[] PROVIDERS = new String[] { AWS, WASABI, BACKBLAZE, ".digitaloceanspaces.com", DREAM_IO, GOOGLE };

	private static final ConcurrentHashMap<String, Object> tokens = new ConcurrentHashMap<String, Object>();
	private static final int READ_LIMIT = 1024 * 1024;
	private static int errorThreshold = 0;
	private static int warnThreshold = 0;

	private static Map<String, S3> instances = new ConcurrentHashMap<String, S3>();
	private static Map<String, S3Cache> caches = new ConcurrentHashMap<String, S3Cache>();

	private static String logName;
	private static Log _log;
	private final String host;
	private final String accessKeyId;
	private final String secretAccessKey;
	private String defaultRegion;

	private final long cacheTimeout;
	private final long liveTimeout;

	private final S3Cache cache;

	private final Log log;
	private final Boolean pathStyleAccess;
	private final Boolean ssl;
	/** buckets a warning about a missing region was already logged for (LDEV-7147) */
	private final Set<String> missingRegionWarned = ConcurrentHashMap.newKeySet();
	private final S3HttpPoolSettings httpPool;
	private final S3BucketSuffix bucketSuffix;

	public static S3 getInstance(S3Properties props, long cache, Config config) {

		String keyS3 = S3Util.credentialsCacheKey(props.getAccessKeyId(), props.getSecretAccessKey()) + ":" + props.getHost() + ":" + props.getDefaultLocation() + ":" + cache + ":" + props.getPathStyleAccess() + ":" + props.getSsl() + ":"
				+ props.getHttpPool().toCacheKey()
				+ (props.getBucketSuffix().isEmpty() ? "" : ":" + props.getBucketSuffix().toCacheKey());
		S3 s3 = instances.get(keyS3);
		if (s3 == null) {
			synchronized (instances) {
				s3 = instances.get(keyS3);
				if (s3 == null) {

					if (errorThreshold == 0) {
						synchronized (AWS) {
							if (errorThreshold == 0) {
								errorThreshold = S3ResourceProvider.toIntValue(S3Util.getSystemPropOrEnvVar("lucee.s3.listErrorThreshold", null), 100000);
							}
						}
					}
					if (warnThreshold == 0) {
						synchronized (AWS) {
							if (warnThreshold == 0) {
								warnThreshold = S3ResourceProvider.toIntValue(S3Util.getSystemPropOrEnvVar("lucee.s3.listWarnThreshold", null), 10000);
							}
						}
					}

					// one cache per credentials and host, independent of the lifetime: a write flushes the entries for every lifetime
					String keyCache = S3Util.credentialsCacheKey(props.getAccessKeyId(), props.getSecretAccessKey()) + ":" + props.getHostWithoutRegion();
					S3Cache c = caches.get(keyCache);
					if (c == null) {
						synchronized (caches) {
							c = caches.get(keyCache);
							if (c == null) {
								caches.put(keyCache, c = new S3Cache(getLog(config)));
							}
						}
					}
				instances.put(keyS3, s3 = new S3(c, props.getAccessKeyId(), props.getSecretAccessKey(), props.getHost(), props.getDefaultLocation(), cache,
						S3.DEFAULT_LIVE_TIMEOUT, props.getCacheRegion(), props.getPathStyleAccess(), props.getSsl(), props.getHttpPool(), props.getBucketSuffix(), config));
				}
			}
		}
		return s3;
	}

	public static Log getLog(Config config) {

		if (_log == null || _log.getClass().getClassLoader() != config.getClass().getClassLoader()) {
			// does the logName exist?
			if (logName == null) {
				synchronized (DEFAULT_HOST) {
					if (logName == null) {
						if (config == null) {
							try {
								config = CFMLEngineFactory.getInstance().getThreadConfig();
							}
							catch (Exception e) {

							}
						}
						if (config != null) {
							try {
								for (String ln: S3Util.getLogNames(config)) {
									if ("s3".equalsIgnoreCase(ln)) {
										logName = ln;
										break;
									}
								}
							}
							catch (Exception e) {}
						}
						if (logName == null) {
							logName = "application";
						}
					}
				}
			}

			if (config != null) {
				_log = config.getLog(logName);
			}
		}
		return _log;
	}

	/**
	 * 
	 * @param c
	 * @param props S3 Properties
	 * @param timeout
	 * @param defaultRegion region used to create new buckets in case no bucket is defined
	 * @param cacheRegions
	 * @param log
	 * @throws S3Exception
	 */
	private S3(S3Cache cache, String accessKeyId, String secretAccessKey, String host, String defaultLocation, long cacheTimeout, long liveTimeout, boolean cacheRegions,
			Boolean pathStyleAccess, Boolean ssl, S3HttpPoolSettings httpPool, S3BucketSuffix bucketSuffix, Config config) {
		this.cache = cache;
		this.bucketSuffix = bucketSuffix == null ? S3BucketSuffix.EMPTY : bucketSuffix;
		this.accessKeyId = accessKeyId;
		this.secretAccessKey = secretAccessKey;
		this.host = host;
		this.cacheTimeout = cacheTimeout;
		this.liveTimeout = liveTimeout;
		cache.registerLifetime(cacheTimeout);
		this.pathStyleAccess = pathStyleAccess;
		this.ssl = ssl;
		this.httpPool = httpPool == null ? S3HttpPoolSettings.fromEnv() : httpPool;
		if (isCustomEndpoint(host)) {
			defaultLocation = S3Util.extractLocationFromHostIfNecessary(defaultLocation, host);
		}
		if (!Util.isEmpty(defaultLocation, true)) {
			try {
				defaultRegion = toString(RegionFactory.getInstance(defaultLocation));
			}
			catch (S3Exception e) {
				defaultRegion = defaultLocation;
			}
		}

		this.log = getLog(config);
		if (!this.bucketSuffix.isEmpty() && this.log != null) {
			this.log.info("S3", "bucket name prefixes or suffixes are active (the prefix and the suffix of the region of a call are added to the bucket name): " + this.bucketSuffix);
		}
		if (cacheRegions) {
			new CacheRegions(this.log).start();
		}
	}

	// ------------------------------------------------------------------------------------------------
	// Bucket name suffix (per region, for example for a DR failover): the methods below are the API
	// used by the functions and the resource provider, they take the bucket name as used in the code
	// (the logical name), add the suffix for the region of the call and hand over to the method with
	// the same name and the postfix "Raw", that works with the name of the bucket on S3.
	// The methods with the postfix "Raw" never add or remove a suffix and must be used when the
	// bucket name comes from S3 itself (for example from a bucket listing).
	// ------------------------------------------------------------------------------------------------

	public S3BucketSuffix getBucketSuffix() {
		return bucketSuffix;
	}

	/**
	 * the name of the bucket on S3 for a bucket name used in the code
	 *
	 * @param bucketName bucket name used in the code
	 * @param region region explicitly defined for the call, can be null, then the region of the
	 *            configuration is used
	 */
	public String toRemoteBucket(String bucketName, String region) throws S3Exception {
		if (bucketSuffix.isEmpty() || bucketName == null) return bucketName;
		String logical = improveBucketName(bucketName);
		if (bucketSuffix.isRegionMissing(logical, region)) handleMissingRegion(logical);
		String remote = bucketSuffix.toRemote(logical, region);
		if (log != null && !remote.equals(bucketName)) log.debug("S3", "bucket [" + bucketName + "] is [" + remote + "] (" + bucketSuffix + ")");
		return remote;
	}

	/**
	 * a mapping is configured, but there is no region for the bucket (LDEV-7147): depending on the
	 * setting bucketMappingMissingRegion nothing happens, a warning is logged (once per bucket) or an
	 * exception is thrown
	 */
	private void handleMissingRegion(String logicalBucket) throws S3Exception {
		int mode = bucketSuffix.getMissingRegion();
		if (mode == S3BucketSuffix.MISSING_REGION_IGNORE) return;
		if (mode == S3BucketSuffix.MISSING_REGION_ERROR) throw new S3Exception(S3BucketSuffix.missingRegionMessage(logicalBucket));
		// warn: once per instance and bucket, the set is limited so a flood of bucket names can not fill
		// the memory (beyond the limit there is no further warning)
		if (log != null && missingRegionWarned.size() < 1000 && missingRegionWarned.add(logicalBucket)) {
			log.warn("S3", S3BucketSuffix.missingRegionMessage(logicalBucket));
		}
	}

	/**
	 * the bucket name used in the code for a bucket name on S3
	 *
	 * @return null if the bucket does not belong to the configured region set (it has not the suffix
	 *         of the region)
	 */
	public String toLogicalBucket(String remoteBucketName) {
		return bucketSuffix.toLogical(remoteBucketName);
	}

	private String rb(String bucketName) throws S3Exception {
		return toRemoteBucket(bucketName, null);
	}

	public Bucket createDirectory(String bucketName, Object acl, String targetRegion) throws S3Exception {
		return createDirectoryRaw(toRemoteBucket(bucketName, targetRegion), acl, targetRegion);
	}

	public void createDirectory(String bucketName, String objectName, Object acl, final String region) throws S3Exception {
		createDirectoryRaw(toRemoteBucket(bucketName, region), objectName, acl, region);
	}

	public void createFile(String bucketName, String objectName, Object acl, String region) throws S3Exception {
		createFileRaw(toRemoteBucket(bucketName, region), objectName, acl, region);
	}

	public ResponseInputStream<GetObjectResponse> getData(String bucketName, String objectName) throws S3Exception {
		return getDataRaw(rb(bucketName), objectName);
	}

	public Query listVersions(String bucketName, String objectName) throws S3Exception, PageException {
		return listVersionsRaw(rb(bucketName), objectName);
	}

	public InputStream getInputStream(String bucketName, String objectName) throws S3Exception {
		return getInputStreamRaw(rb(bucketName), objectName);
	}

	public S3Object getInfo(String bucketName, String objectName) throws S3Exception {
		return getInfoRaw(rb(bucketName), objectName);
	}

	public URL generatePresignedURL(String bucketName, String objectName, Date expireDate, String httpMethod, String sseAlgorithm, String sseCustomerKey, String checksum,
			String contentType, String contentDisposition, String contentEncoding, String versionId, Boolean zeroByteContent, Struct customResponseHeaders,
			String cacheControl, String expires, String contentLanguage) throws S3Exception {
		return generatePresignedURL(bucketName, objectName, expireDate, httpMethod, sseAlgorithm, sseCustomerKey, checksum, contentType, contentDisposition, contentEncoding,
				versionId, zeroByteContent, customResponseHeaders, cacheControl, expires, contentLanguage, null, null);
	}

	public URL generatePresignedURL(String bucketName, String objectName, Date expireDate, String httpMethod, String sseAlgorithm, String sseCustomerKey, String checksum,
			String contentType, String contentDisposition, String contentEncoding, String versionId, Boolean zeroByteContent, Struct customResponseHeaders,
			String cacheControl, String expires, String contentLanguage, Struct requestHeaders, Object acl) throws S3Exception {
		return generatePresignedURL(bucketName, objectName, expireDate, httpMethod, sseAlgorithm, sseCustomerKey, checksum, contentType, contentDisposition, contentEncoding,
				versionId, zeroByteContent, customResponseHeaders, cacheControl, expires, contentLanguage, requestHeaders, acl, null, null);
	}

	/**
	 * @param uploadId with partNumber: the URL is the presigned URL of a part of a multipart upload
	 *            (UploadPart, PUT), can be null
	 * @param partNumber number of the part (1 - 10000), can be null
	 */
	public URL generatePresignedURL(String bucketName, String objectName, Date expireDate, String httpMethod, String sseAlgorithm, String sseCustomerKey, String checksum,
			String contentType, String contentDisposition, String contentEncoding, String versionId, Boolean zeroByteContent, Struct customResponseHeaders,
			String cacheControl, String expires, String contentLanguage, Struct requestHeaders, Object acl, String uploadId, Integer partNumber) throws S3Exception {
		return generatePresignedURLRaw(rb(bucketName), objectName, expireDate, httpMethod, sseAlgorithm, sseCustomerKey, checksum, contentType, contentDisposition, contentEncoding,
				versionId, zeroByteContent, customResponseHeaders, cacheControl, expires, contentLanguage, requestHeaders, acl, uploadId, partNumber);
	}

	public String generateURI(String bucketName, String objectName, short uriStyle, boolean secure) throws S3Exception {
		return generateURIRaw(rb(bucketName), objectName, uriStyle, secure);
	}

	/**
	 * @param location region of the call, when set the URL is created without any request (no lookup of
	 *            the region of the bucket) and the bucket name is mapped for that region, can be null
	 * @param encode encode the object name for the URL (per path segment, RFC 3986)
	 */
	public String generateURI(String bucketName, String objectName, short uriStyle, boolean secure, String location, boolean encode) throws S3Exception {
		return generateURIRaw(toRemoteBucket(bucketName, location), objectName, uriStyle, secure, location, encode);
	}

	/**
	 * lists all buckets (and optional everything in them), buckets that do not belong to the
	 * configured region set are not part of the result (their name is not the name of a bucket as used
	 * in the code). The bucket name of the returned objects is the name on S3, use
	 * {@link #toLogicalBucket(String)} to get the name used in the code.
	 */
	public List<S3Info> list(boolean recursive, boolean listPseudoFolder) throws S3Exception {
		List<S3Info> list = listRaw(recursive, listPseudoFolder);
		if (bucketSuffix.isEmpty()) return list;
		List<S3Info> visible = new ArrayList<S3Info>();
		for (S3Info info: list) {
			if (toLogicalBucket(info.getBucketName()) != null) visible.add(info);
		}
		return visible;
	}

	public List<ResponseInputStream<GetObjectResponse>> listObjects(String bucketName) throws S3Exception {
		return listObjectsRaw(rb(bucketName));
	}

	public Query listObjectsAsQuery(String bucketName, int maxKeys, ListListener listener) throws S3Exception, PageException {
		return listObjectsAsQueryRaw(rb(bucketName), maxKeys, listener);
	}

	public List<S3Info> list(String bucketName, final String objectName, boolean recursive, boolean listPseudoFolder, boolean onlyChildren, boolean noCache,
			S3InfoListener listener) throws S3Exception {
		return listRaw(rb(bucketName), objectName, recursive, listPseudoFolder, onlyChildren, noCache, listener);
	}

	public boolean exists(String bucketName) throws S3Exception {
		return existsRaw(rb(bucketName));
	}

	public boolean isDirectory(String bucketName, String objectName) throws S3Exception {
		return isDirectoryRaw(rb(bucketName), objectName);
	}

	public boolean isFile(String bucketName, String objectName) throws S3Exception {
		return isFileRaw(rb(bucketName), objectName);
	}

	public boolean exists(String bucketName, String objectName) throws S3Exception {
		return existsRaw(rb(bucketName), objectName);
	}

	public String getContentType(String bucketName, String objectName) throws S3Exception {
		return getContentTypeRaw(rb(bucketName), objectName);
	}

	public S3Info get(String bucketName, final String objectName) throws S3Exception {
		return getRaw(rb(bucketName), objectName);
	}

	public S3BucketWrapper get(String bucketName) throws S3Exception {
		return getRaw(rb(bucketName));
	}

	public void delete(String bucketName, boolean force) throws S3Exception {
		deleteRaw(rb(bucketName), force);
	}

	public void delete(String bucketName, String objectName, boolean force) throws S3Exception {
		deleteRaw(rb(bucketName), objectName, force);
	}

	public void clear(String bucketName, long maxAge) throws S3Exception {
		clearRaw(rb(bucketName), maxAge);
	}

	public void copyObject(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion) throws S3Exception {
		copyObjectRaw(rb(srcBucketName), srcObjectName, toRemoteBucket(trgBucketName, targetRegion), trgObjectName, acl, targetRegion);
	}

	public void moveObject(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion) throws S3Exception {
		moveObjectRaw(rb(srcBucketName), srcObjectName, toRemoteBucket(trgBucketName, targetRegion), trgObjectName, acl, targetRegion);
	}

	public List<String> copyDirectory(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion)
			throws S3Exception {
		return copyDirectoryRaw(rb(srcBucketName), srcObjectName, toRemoteBucket(trgBucketName, targetRegion), trgObjectName, acl, targetRegion);
	}

	public void moveDirectory(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion) throws S3Exception {
		moveDirectoryRaw(rb(srcBucketName), srcObjectName, toRemoteBucket(trgBucketName, targetRegion), trgObjectName, acl, targetRegion);
	}

	public void write(String bucketName, String objectName, String data, String mimeType, Charset charset, Object acl, String region) throws IOException {
		writeRaw(toRemoteBucket(bucketName, region), objectName, data, mimeType, charset, acl, region);
	}

	public void write(String bucketName, String objectName, byte[] data, String mimeType, Object acl, String region) throws IOException {
		writeRaw(toRemoteBucket(bucketName, region), objectName, data, mimeType, acl, region);
	}

	public void write(String bucketName, String objectName, File file, Object acl, String region) throws IOException {
		writeRaw(toRemoteBucket(bucketName, region), objectName, file, acl, region);
	}

	public void write(String bucketName, String objectName, Resource res, Object acl, String region) throws IOException {
		writeRaw(toRemoteBucket(bucketName, region), objectName, res, acl, region);
	}

	public Struct getMetaDataStruct(String bucketName, String objectName) throws S3Exception {
		return getMetaDataStructRaw(rb(bucketName), objectName);
	}

	public Struct getMetaData(String bucketName, String objectName) throws S3Exception {
		return getMetaDataRaw(rb(bucketName), objectName);
	}

	/**
	 * the metadata of an object with a single HEAD request (no listing, no ACL lookup), see
	 * getMetaDataLeanRaw
	 */
	public Struct getMetaDataLean(String bucketName, String objectName) throws S3Exception {
		return getMetaDataLeanRaw(rb(bucketName), objectName);
	}

	public HeadObjectResponse getObjectMetadata(String bucketName, String objectName) throws S3Exception {
		return getObjectMetadataRaw(rb(bucketName), objectName);
	}

	public void setLastModified(String bucketName, String objectName, long time) throws S3Exception {
		setLastModifiedRaw(rb(bucketName), objectName, time);
	}

	public void setMetaData(String bucketName, String objectName, Struct metadata) throws PageException, S3Exception {
		setMetaDataRaw(rb(bucketName), objectName, metadata);
	}

	public void setMetaDataAsMap(String bucketName, String objectName, Map<String, String> metadata) throws S3Exception {
		setMetaDataAsMapRaw(rb(bucketName), objectName, metadata);
	}

	public void addAccessControlList(String bucketName, String objectName, Object objACL) throws S3Exception, PageException {
		addAccessControlListRaw(rb(bucketName), objectName, objACL);
	}

	public void setAccessControlList(AmazonS3Client client, String bucketName, String objectName, Object objACL) throws S3Exception {
		setAccessControlListRaw(client, rb(bucketName), objectName, objACL);
	}

	public Array getAccessControlList(String bucketName, String objectName) throws S3Exception {
		return getAccessControlListRaw(rb(bucketName), objectName);
	}

	public URL url(String bucketName, String objectName, long time) throws S3Exception {
		return urlRaw(rb(bucketName), objectName, time);
	}

	public Region getBucketRegion(String bucketName, boolean loadIfNecessary) throws S3Exception {
		return getBucketRegionRaw(rb(bucketName), loadIfNecessary);
	}

	// the variants with the additional arguments added by the object options, ranges, ignoreMissing, ... (same rule as above)

	/**
	 * @param range {start, end} of the bytes to read, end can be Long.MAX_VALUE for no end, null for the whole object
	 * @param versionId version of the object to read, null for the latest version
	 */
	public ResponseInputStream<GetObjectResponse> getData(String bucketName, String objectName, long[] range, String versionId) throws S3Exception {
		return getDataRaw(rb(bucketName), objectName, range, versionId);
	}

	public Query listObjectsAsQuery(String bucketName, int maxKeys, ListListener listener, String delimiter, String startAfter, long maxResults, String prefix)
			throws S3Exception, PageException {
		return listObjectsAsQueryRaw(rb(bucketName), maxKeys, listener, delimiter, startAfter, maxResults, prefix);
	}

	public void delete(String bucketName, boolean force, boolean ignoreMissing) throws S3Exception {
		deleteRaw(rb(bucketName), force, ignoreMissing);
	}

	public void delete(String bucketName, String objectName, boolean force, boolean ignoreMissing) throws S3Exception {
		deleteRaw(rb(bucketName), objectName, force, ignoreMissing);
	}

	/**
	 * deletes several objects, the requests are sent in batches of 1000 keys (the maximum of the
	 * DeleteObjects operation of S3)
	 * 
	 * @param keys the objects to delete, with a version id only that version is deleted
	 */
	public S3DeleteResult deleteObjects(String bucketName, List<ObjectIdentifier> keys) throws S3Exception {
		return deleteObjectsRaw(rb(bucketName), keys);
	}

	public void copyObject(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion, ObjectOptions opts)
			throws S3Exception {
		copyObjectRaw(rb(srcBucketName), srcObjectName, toRemoteBucket(trgBucketName, targetRegion), trgObjectName, acl, targetRegion, opts);
	}

	public void moveObject(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion, ObjectOptions opts)
			throws S3Exception {
		moveObjectRaw(rb(srcBucketName), srcObjectName, toRemoteBucket(trgBucketName, targetRegion), trgObjectName, acl, targetRegion, opts);
	}

	public void write(String bucketName, String objectName, String data, String mimeType, Charset charset, Object acl, String region, ObjectOptions opts) throws IOException {
		writeRaw(toRemoteBucket(bucketName, region), objectName, data, mimeType, charset, acl, region, opts);
	}

	public void write(String bucketName, String objectName, byte[] data, String mimeType, Object acl, String region, ObjectOptions opts) throws IOException {
		writeRaw(toRemoteBucket(bucketName, region), objectName, data, mimeType, acl, region, opts);
	}

	public void write(String bucketName, String objectName, File file, Object acl, String region, ObjectOptions opts) throws IOException {
		writeRaw(toRemoteBucket(bucketName, region), objectName, file, acl, region, opts);
	}

	public void write(String bucketName, String objectName, Resource res, Object acl, String region, ObjectOptions opts) throws IOException {
		writeRaw(toRemoteBucket(bucketName, region), objectName, res, acl, region, opts);
	}

	public void setMetaData(String bucketName, String objectName, Struct metadata, boolean merge) throws PageException, S3Exception {
		setMetaDataRaw(rb(bucketName), objectName, metadata, merge);
	}

	public void setMetaDataAsMap(String bucketName, String objectName, Map<String, String> metadata, boolean merge) throws S3Exception {
		setMetaDataAsMapRaw(rb(bucketName), objectName, metadata, merge);
	}

	public String getHost() {
		return host;
	}

	public String getAccessKeyId() {
		return accessKeyId;
	}

	public String getSecretAccessKey() {
		return secretAccessKey;
	}

	/**
	 * 
	 * @param bucketName name of the bucket to create
	 * @param acl access control list
	 * @param region region (location) of the new bucket, if not defined, the default region defined
	 *            with the constructor is used
	 * @return the bucket created
	 * @throws S3Exception
	 */
	public Bucket createDirectoryRaw(String bucketName, Object acl, String targetRegion) throws S3Exception {
		// flushExists(bucketName);
		bucketName = improveBucketName(bucketName);
		targetRegion = improveLocation(targetRegion);

		final String bn = bucketName;

		try {
			String region;
			if (Util.isEmpty(targetRegion)) region = defaultRegion;
			else region = targetRegion;

			Bucket b;
			AmazonS3Client client = getAmazonS3(null, region);
			try {
				b = createBucket(client, bn, acl);
				if (log != null) log.debug("S3", "created bucket [" + bucketName + "]");
			}
			catch (AwsServiceException ase) {
				// TODO better way to handle this situation
				// The authorization header is malformed; the region 'us-east-1' is wrong; expecting 'us-east-2'
				if (Util.isEmpty(targetRegion) && "AuthorizationHeaderMalformed".equals(errorCode(ase)) && errorMessage(ase).indexOf("is wrong; expecting") != -1) {
					String expectedRegion = extractExpectedRegion(errorMessage(ase), ase);
					if (expectedRegion != null && !expectedRegion.equalsIgnoreCase(defaultRegion)) {
						client = getAmazonS3(null, expectedRegion);
						b = createBucket(client, bn, acl);
						if (log != null) log.debug("S3", "created bucket [" + bucketName + "]");
						return b;
					}
				}
				if (!Util.isEmpty(targetRegion)) throw new S3Exception("could not create bucket [" + bucketName + "] with defined region [" + targetRegion + "]", ase);
				if (!Util.isEmpty(region)) throw new S3Exception("could not create bucket [" + bucketName + "] with region [" + region + "]", ase);
				throw new S3Exception("could not create bucket [" + bucketName + "]", ase);
			}
			finally {
				client.release();
			}

			if (!Util.isEmpty(region)) {
				cache.bucketRegions.put(bucketName, RegionFactory.getInstance(region));
			}
			flushExists(bucketName, false);
			return b;
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se, "could not create the bucket [" + bucketName
					+ "], please consult the following website to learn about Bucket Restrictions and limitations: https://docs.aws.amazon.com/AmazonS3/latest/dev/BucketRestrictions.html");
		}
	}

	/**
	 * creates the bucket in the region of the client (no location constraint for us-east-1)
	 */
	private static Bucket createBucket(AmazonS3Client client, String bucketName, Object acl) throws S3Exception {
		String location = client.getRegionName();
		CreateBucketRequest.Builder b = CreateBucketRequest.builder().bucket(bucketName).overrideConfiguration(ovr());
		if (location != null && !location.isEmpty() && !"us-east-1".equalsIgnoreCase(location) && !"US".equals(location)) {
			b.createBucketConfiguration(c -> c.locationConstraint(location));
		}
		if (acl != null) setACL(b, acl);
		client.call(c -> c.createBucket(b.build()));
		return Bucket.builder().name(bucketName).build();
	}

	private String extractExpectedRegion(String msg, AwsServiceException ase) {

		// The authorization header is malformed; the region 'us-east-1' is wrong; expecting 'us-east-2'
		int startIndex = msg.indexOf("expecting '");
		if (startIndex != -1) {
			int endIndex = msg.indexOf("'", startIndex + 11);
			if (endIndex > startIndex) {
				try {
					return toString(RegionFactory.getInstance(msg.substring(startIndex + 11, endIndex)));
				}
				catch (S3Exception e) {
					if (log != null) log.error("s3", e);
				}
			}
		}
		throw ase;
	}

	/**
	 * a cache entry stores the time it was loaded (cachedAt), the lifetime is the one of the reader
	 * (cacheTimeout of this instance), so instances with different lifetimes can share one cache, and
	 * an entry loaded with a long lifetime is not served to a reader with a shorter one. A lifetime of
	 * 0 or less never reads from the cache.
	 */
	private boolean isFresh(long cachedAt) {
		return cacheTimeout > 0 && cachedAt + cacheTimeout >= System.currentTimeMillis();
	}

	/**
	 * 
	 * @param bucketName target bucket to create if not already exists
	 * @param objectName object to create
	 * @param acl access control list
	 * @param region if bucket is not already existing, it get created using that region, if it is not
	 *            defined the default region defined with the constructor is used
	 * @throws S3Exception
	 */
	public void createDirectoryRaw(String bucketName, String objectName, Object acl, final String region) throws S3Exception {
		if (Util.isEmpty(objectName)) {
			createDirectoryRaw(bucketName, acl, region);
			return;
		}

		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName, true);
		flushExists(bucketName, objectName);
		try {
			// create meta-data for your folder and set content-length to 0

			// create a PutObjectRequest passing the folder name suffixed by /
			PutObjectRequest.Builder pb = PutObjectRequest.builder().bucket(bucketName).key(objectName).contentType("application/x-directory").contentLength(0L)
					.overrideConfiguration(ovr());
			if (acl != null) setACL(pb, acl);
			PutObjectRequest por = pb.build();

			// send request to S3 to create folder
			AmazonS3Client client = getAmazonS3(bucketName, region);
			try {
				client.call(c -> c.putObject(por, RequestBody.empty()));
				flushExists(bucketName, objectName);
				if (log != null) log.debug("S3", "put object (directory) [" + bucketName + "/" + objectName + "]");
			}
			catch (AwsServiceException ase) {
				if ("NoSuchBucket".equals(errorCode(ase))) {
					createDirectoryRaw(bucketName, acl, region);
					client.call(c -> c.putObject(por, RequestBody.empty()));
					flushExists(bucketName, objectName);
					if (log != null) log.debug("S3", "put object (directory) [" + bucketName + "/" + objectName + "]");
				}
				else throw toS3Exception(ase);
			}
			finally {
				client.release();
			}

		}
		catch (AwsServiceException ase) {
			throw toS3Exception(ase);
		}
	}

	/**
	 * 
	 * @param bucketName target bucket to create if not already exists
	 * @param objectName object to create
	 * @param acl access control list
	 * @param region if bucket is not already existing, it get created using that region, if it is not
	 *            defined the default region defined with the constructor is used
	 * @throws S3Exception
	 */
	public void createFileRaw(String bucketName, String objectName, Object acl, String region) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName, false);

		flushExists(bucketName, objectName);


		// create a PutObjectRequest passing the folder name suffixed by /
		PutObjectRequest.Builder pb = PutObjectRequest.builder().bucket(bucketName).key(objectName).contentLength(0L).overrideConfiguration(ovr());
		if (acl != null) setACL(pb, acl);
		PutObjectRequest por = pb.build();
		try {
			AmazonS3Client client = getAmazonS3(bucketName, region);
			// send request to S3 to create folder
			try {
				client.call(c -> c.putObject(por, RequestBody.empty()));
				flushExists(bucketName, objectName);
				if (log != null) log.debug("S3", "put object (file) [" + bucketName + "/" + objectName + "]");
			}
			catch (AwsServiceException ase) {
				if ("NoSuchBucket".equals(errorCode(ase))) {
					createDirectoryRaw(bucketName, acl, region);
					client.call(c -> c.putObject(por, RequestBody.empty()));
					flushExists(bucketName, objectName);
					if (log != null) log.debug("S3", "put object (file) [" + bucketName + "/" + objectName + "]");
				}
				else throw toS3Exception(ase);
			}
			finally {
				client.release();
			}

		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
	}

	public ResponseInputStream<GetObjectResponse> getDataRaw(String bucketName, String objectName) throws S3Exception {
		return getDataRaw(bucketName, objectName, null, null);
	}

	/**
	 * @param range {start, end} of the bytes to read, end can be Long.MAX_VALUE for no end, null for the
	 *            whole object
	 * @param versionId version of the object to read, null for the latest version
	 */
	public ResponseInputStream<GetObjectResponse> getDataRaw(String bucketName, String objectName, long[] range, String versionId) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);

		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			if (log != null) log.debug("S3", "get data from [" + bucketName + "/" + objectName + "]" + (Util.isEmpty(versionId, true) ? "" : " version [" + versionId + "]")
					+ (range == null ? "" : " range [" + range[0] + "-" + (range[1] == Long.MAX_VALUE ? "" : range[1]) + "]"));
			return getObject(client, bucketName, objectName, Util.isEmpty(versionId, true) ? null : versionId.trim(),
					range == null ? null : ("bytes=" + range[0] + "-" + (range[1] == Long.MAX_VALUE ? "" : String.valueOf(range[1]))));
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			client.release();
		}
	}

	public Query listVersionsRaw(String bucketName, String objectName) throws S3Exception, PageException {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Creation creator = eng.getCreationUtil();
		Cast caster = eng.getCastUtil();
		Query data = creator.createQuery(new String[] { "id", "lasModified", "size", "etag", "stotageClass", "owner", "isLatest" }, 0, "versions");
		int row;
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {

			ListObjectVersionsRequest.Builder request = ListObjectVersionsRequest.builder().bucket(bucketName).overrideConfiguration(ovr());
			if (objectName != null) request.prefix(objectName);

			if (log != null) log.debug("S3", "read versions from [" + bucketName + "/" + objectName + "]");

			ListObjectVersionsResponse versionListing;
			do {
				ListObjectVersionsRequest req = request.build();
				versionListing = client.call(c -> c.listObjectVersions(req));
				for (ObjectVersion versionSummary: versions(versionListing)) {
					row = data.addRow();
					data.setAt("id", row, versionSummary.versionId());
					data.setAt("lasModified", row, caster.toDatetime(toDate(versionSummary.lastModified()), null));
					data.setAt("isLatest", row, Boolean.TRUE.equals(versionSummary.isLatest()));
					data.setAt("size", row, versionSummary.size() == null ? 0L : versionSummary.size().longValue());
					data.setAt("etag", row, removeQuotes(versionSummary.eTag()));
					data.setAt("stotageClass", row, versionSummary.storageClassAsString());
					data.setAt("owner", row, versionSummary.owner() == null ? "" : versionSummary.owner().displayName());
				}
				request.keyMarker(versionListing.nextKeyMarker());
				request.versionIdMarker(versionListing.nextVersionIdMarker());
			}
			while (Boolean.TRUE.equals(versionListing.isTruncated()));
			return data;
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			client.release();
		}
	}

	public InputStream getInputStreamRaw(String bucketName, String objectName) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName, false);

		try {
			return new org.lucee.extension.resource.s3.util.S3ObjectInputStream(getDataRaw(bucketName, objectName));
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
	}

	public S3Object getInfoRaw(String bucketName, String objectName) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);

		if (log != null) log.debug("S3", "get info [" + bucketName + "/" + objectName + "]");
		S3Info info = getRaw(bucketName, objectName);
		if (info instanceof StorageObjectWrapper) {
			return ((StorageObjectWrapper) info).getStorageObject();
		}
		return null;
	}

	/**
	 * Generates a pre-signed URL for Amazon S3 operations with various custom parameters.
	 * 
	 * @param bucketName The name of the S3 bucket.
	 * @param objectName The key of the S3 object.
	 * @param expireDate The expiration date for the pre-signed URL.
	 * @param httpMethod The desired HTTP method (e.g., GET, PUT). Defaults to GET.
	 * @param sseAlgorithm The desired server-side encryption algorithm, valid values are AES256 or KMS.
	 * @param sseCustomerKey The server-side encryption customer-provided key.
	 * @param checksum The base64 encoded MD5 checksum of the object's content.
	 * @param contentType The MIME type of the object (e.g., "text/plain").
	 * @param contentDisposition Specifies presentational information for the object, like "attachment;
	 *            filename=\"filename.pdf\"".
	 * @param contentEncoding Specifies content encodings applied to the object, like gzip.
	 * @param versionId The version ID of the object if versioning is enabled.
	 * @param zeroByteContent A flag to specify if the object has zero-byte content.
	 * @param customResponseHeaders Struct of custom response headers. Keys starting with "response-"
	 *            (e.g. "response-cache-control") are S3 response header overrides, all other keys are
	 *            custom metadata prefixed with "x-amz-meta-" (prefix is optional).
	 * @param cacheControl Cache-Control header S3 returns with the response (GET only).
	 * @param expires Expires header S3 returns with the response (GET only).
	 * @param contentLanguage Content-Language header S3 returns with the response (GET only).
	 * 
	 * @return The generated pre-signed URL.
	 * 
	 * @throws S3Exception If there's an issue generating the pre-signed URL or invalid input
	 *             parameters.
	 */
	public URL generatePresignedURLRaw(String bucketName, String objectName, Date expireDate, String httpMethod, String sseAlgorithm, String sseCustomerKey, String checksum,
			String contentType, String contentDisposition, String contentEncoding, String versionId, Boolean zeroByteContent, Struct customResponseHeaders,
			String cacheControl, String expires, String contentLanguage) throws S3Exception {
		return generatePresignedURLRaw(bucketName, objectName, expireDate, httpMethod, sseAlgorithm, sseCustomerKey, checksum, contentType, contentDisposition, contentEncoding,
				versionId, zeroByteContent, customResponseHeaders, cacheControl, expires, contentLanguage, null, null);
	}

	/**
	 * @param requestHeaders request headers that are signed into the URL (X-Amz-SignedHeaders), the
	 *            client must send them with exactly these values, see toSignedRequestHeaders
	 * @param acl canned ACL, shortcut for the request header x-amz-acl
	 */
	public URL generatePresignedURLRaw(String bucketName, String objectName, Date expireDate, String httpMethod, String sseAlgorithm, String sseCustomerKey, String checksum,
			String contentType, String contentDisposition, String contentEncoding, String versionId, Boolean zeroByteContent, Struct customResponseHeaders,
			String cacheControl, String expires, String contentLanguage, Struct requestHeaders, Object acl) throws S3Exception {
		return generatePresignedURLRaw(bucketName, objectName, expireDate, httpMethod, sseAlgorithm, sseCustomerKey, checksum, contentType, contentDisposition, contentEncoding,
				versionId, zeroByteContent, customResponseHeaders, cacheControl, expires, contentLanguage, requestHeaders, acl, null, null);
	}

	/**
	 * @param uploadId with partNumber: the URL is the presigned URL of a part of a multipart upload
	 *            (UploadPart, PUT), can be null
	 * @param partNumber number of the part (1 - 10000), can be null
	 */
	public URL generatePresignedURLRaw(String bucketName, String objectName, Date expireDate, String httpMethod, String sseAlgorithm, String sseCustomerKey, String checksum,
			String contentType, String contentDisposition, String contentEncoding, String versionId, Boolean zeroByteContent, Struct customResponseHeaders,
			String cacheControl, String expires, String contentLanguage, Struct requestHeaders, Object acl, String uploadId, Integer partNumber) throws S3Exception {
		// LDEV-7143: the presigned URL of a part of a multipart upload
		if (Util.isEmpty(uploadId, true)) uploadId = null;
		if (uploadId != null || partNumber != null) {
			if (uploadId == null || partNumber == null) throw new S3Exception("the arguments uploadId and partNumber (1 - 10000) can only be used together");
			if (partNumber.intValue() < 1 || partNumber.intValue() > 10000) throw new S3Exception("invalid partNumber [" + partNumber + "], it must be between 1 and 10000");
			if (!Util.isEmpty(httpMethod, true) && !"PUT".equalsIgnoreCase(httpMethod.trim()))
				throw new S3Exception("invalid http method [" + httpMethod + "] for the part of a multipart upload, it must be PUT");
			httpMethod = "PUT";
			if (!Util.isEmpty(versionId, true)) throw new S3Exception("the arguments versionId and uploadId can not be used together");
			uploadId = uploadId.trim();
			boolean responseOverride = !Util.isEmpty(contentDisposition, true) || !Util.isEmpty(contentEncoding, true) || !Util.isEmpty(cacheControl, true)
					|| !Util.isEmpty(expires, true) || !Util.isEmpty(contentLanguage, true);
			if (!responseOverride && customResponseHeaders != null) {
				Iterator<Key> it = customResponseHeaders.keyIterator();
				while (it.hasNext()) {
					if (it.next().getString().trim().toLowerCase().startsWith("response-")) {
						responseOverride = true;
						break;
					}
				}
			}
			if (responseOverride) throw new S3Exception("response header overrides can not be used for the part of a multipart upload (uploadId)");
		}
		// validated before anything else, the arguments of the dedicated headers are compared as passed
		Map<String, String> signedHeaders = toSignedRequestHeaders(requestHeaders, acl, contentType, checksum, sseAlgorithm);
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);
		if (log != null) log.debug("S3", "generate presigned URL for  [" + bucketName + "/" + objectName + "]");
		// http method
		SdkHttpMethod method;
		if (Util.isEmpty(httpMethod, true)) method = SdkHttpMethod.GET;
		else {
			String tmp = httpMethod.trim().toUpperCase();
			if ("DELETE".equals(tmp)) method = SdkHttpMethod.DELETE;
			else if ("GET".equals(tmp)) method = SdkHttpMethod.GET;
			else if ("HEAD".equals(tmp)) method = SdkHttpMethod.HEAD;
			else if ("PATCH".equals(tmp)) method = SdkHttpMethod.PATCH;
			else if ("POST".equals(tmp)) method = SdkHttpMethod.POST;
			else if ("PUT".equals(tmp)) method = SdkHttpMethod.PUT;
			else throw new S3Exception("invalid http method defintion [" + httpMethod + "], valid values are [DELETE, GET, HEAD, PATCH, POST, PUT]");
		}

		// sse algorithm (header value)
		String algorithm = null;
		if (!Util.isEmpty(sseAlgorithm, true)) {
			String tmp = sseAlgorithm.trim().toUpperCase();
			if ("AES256".equals(tmp)) algorithm = "AES256";
			else if ("KMS".equals(tmp)) algorithm = "aws:kms";
			else throw new S3Exception("invalid SSE Algorithm defintion [" + sseAlgorithm + "], valid values are [AES256,KMS]");
		}

		// response header overrides (response-*), in the order SDK v1 added them to the URL
		String rhContentType = null, rhContentLanguage = null, rhExpires = null, rhCacheControl = null, rhContentDisposition = null, rhContentEncoding = null;
		boolean overrides = false;
		String key;
		// sse key
		if (Util.isEmpty(sseCustomerKey, true)) key = null;
		else key = sseCustomerKey.trim();
		if (algorithm != null && key != null) throw new S3Exception("sseAlgorithm (SSE-S3, SSE-KMS) and sseCustomerKey (SSE-C) can not be used together, use one of them");
		// checksum
		if (Util.isEmpty(checksum, true)) checksum = null;
		else checksum = checksum.trim();
		// content disposition
		if (!Util.isEmpty(contentDisposition, true)) {
			overrides = true;
			rhContentDisposition = contentDisposition.trim(); // example input: attachment; filename=\"filename.pdf\"
		}
		// content encoding
		if (!Util.isEmpty(contentEncoding, true)) {
			overrides = true;
			rhContentEncoding = contentEncoding.trim(); // example input: gzip
		}
		// content type
		if (Util.isEmpty(contentType, true)) contentType = null;
		else {
			if (overrides) {
				rhContentType = contentType.trim();
				contentType = null; // not necessary to set this separatly anymore
			}
			else contentType = contentType.trim();
		}
		// a Content-Type in the signed headers is set as custom request header, not a second time
		if (contentType != null && signedHeaders != null && signedHeaders.containsKey("content-type")) contentType = null;
		// cache control, expires, content language
		if (!Util.isEmpty(cacheControl, true)) {
			overrides = true;
			rhCacheControl = cacheControl.trim(); // example input: public, max-age=86400
		}
		if (!Util.isEmpty(expires, true)) {
			overrides = true;
			rhExpires = expires.trim();
		}
		if (!Util.isEmpty(contentLanguage, true)) {
			overrides = true;
			rhContentLanguage = contentLanguage.trim();
		}
		// custom response headers: "response-*" keys are response header overrides, all others are user
		// metadata (prefixed with "x-amz-meta-")
		Map<String, String> customMetadata = null;
		if (customResponseHeaders != null && !customResponseHeaders.isEmpty()) {
			CFMLEngine eng = CFMLEngineFactory.getInstance();
			Cast caster = eng.getCastUtil();
			Iterator<Entry<Key, Object>> it = customResponseHeaders.entryIterator();
			Entry<Key, Object> e;
			String name, lcName, value;
			try {
				while (it.hasNext()) {
					e = it.next();
					name = e.getKey().getString().trim();
					value = caster.toString(e.getValue());
					lcName = name.toLowerCase();
					if (lcName.startsWith("response-")) {
						if (isResponseHeaderOverride(lcName)) overrides = true;
						if (RESPONSE_HEADER_CACHE_CONTROL.equals(lcName)) rhCacheControl = value;
						else if (RESPONSE_HEADER_CONTENT_DISPOSITION.equals(lcName)) rhContentDisposition = value;
						else if (RESPONSE_HEADER_CONTENT_ENCODING.equals(lcName)) rhContentEncoding = value;
						else if (RESPONSE_HEADER_CONTENT_LANGUAGE.equals(lcName)) rhContentLanguage = value;
						else if (RESPONSE_HEADER_CONTENT_TYPE.equals(lcName)) rhContentType = value;
						else if (RESPONSE_HEADER_EXPIRES.equals(lcName)) rhExpires = value;
						else {
							// any other response-* parameter is passed through unprefixed
							if (customMetadata == null) customMetadata = new LinkedHashMap<String, String>();
							customMetadata.put(name, value);
						}
					}
					else {
						if (!lcName.startsWith(USER_METADATA_PREFIX)) name = USER_METADATA_PREFIX + name;
						if (customMetadata == null) customMetadata = new LinkedHashMap<String, String>();
						customMetadata.put(name, value);
					}
				}
			}
			catch (PageException pe) {
				throw toS3Exception(pe);
			}
		}

		// version id
		if (Util.isEmpty(versionId, true)) versionId = null;
		else versionId = versionId.trim();

		// a . in the bucket name does not work with virtual host style (certificate), so always path style, otherwise
		// use the setting (null: decided by the client, a custom host like MinIO needs path style)
		boolean isDotInBucket = bucketName.indexOf('.') != -1;
		AmazonS3Client client = getAmazonS3(bucketName, null, isDotInBucket ? Boolean.TRUE : this.pathStyleAccess);
		try {
			// query parameters: version, the parameters of the request, the response header overrides
			Map<String, String> params = new LinkedHashMap<String, String>();
			if (versionId != null) params.put("versionId", versionId);
			if (uploadId != null) {
				// signed query parameters, the documented way to presign UploadPart
				params.put("uploadId", uploadId);
				params.put("partNumber", partNumber.toString());
			}
			if (customMetadata != null) params.putAll(customMetadata);
			if (overrides) {
				if (rhContentType != null) params.put(RESPONSE_HEADER_CONTENT_TYPE, rhContentType);
				if (rhContentLanguage != null) params.put(RESPONSE_HEADER_CONTENT_LANGUAGE, rhContentLanguage);
				if (rhExpires != null) params.put(RESPONSE_HEADER_EXPIRES, rhExpires);
				if (rhCacheControl != null) params.put(RESPONSE_HEADER_CACHE_CONTROL, rhCacheControl);
				if (rhContentDisposition != null) params.put(RESPONSE_HEADER_CONTENT_DISPOSITION, rhContentDisposition);
				if (rhContentEncoding != null) params.put(RESPONSE_HEADER_CONTENT_ENCODING, rhContentEncoding);
			}
			// signed headers: they must be sent with the request
			Map<String, String> headers = new LinkedHashMap<String, String>();
			if (contentType != null) headers.put("Content-Type", contentType);
			if (checksum != null) headers.put("Content-MD5", checksum);
			if (key != null) {
				headers.put("x-amz-server-side-encryption-customer-algorithm", "AES256");
				headers.put("x-amz-server-side-encryption-customer-key", key);
				try {
					headers.put("x-amz-server-side-encryption-customer-key-MD5",
							java.util.Base64.getEncoder().encodeToString(java.security.MessageDigest.getInstance("MD5").digest(java.util.Base64.getDecoder().decode(key))));
				}
				catch (Exception ex) {
					throw SdkClientException.create(ex.getMessage(), ex);
				}
			}
			if (algorithm != null) headers.put("x-amz-server-side-encryption", algorithm);
			if (expireDate != null) {
				if (expireDate.getTime() < System.currentTimeMillis()) throw new S3Exception("the optional expire date must be un the future");
			}
			// signed request headers (added to the request before signing, so they are in X-Amz-SignedHeaders)
			if (signedHeaders != null) headers.putAll(signedHeaders);

			return client.presign(method, bucketName, objectName, expireDate, headers, params);
		}
		catch (AwsServiceException ase) {
			throw toS3Exception(ase);
		}
		finally {
			client.release();
		}

	}

	// headers the signer sets itself, they can not be passed as signed request headers
	private static final Set<String> PRESIGN_RESERVED_HEADERS = new HashSet<>(java.util.Arrays.asList("host", "authorization", "x-amz-security-token", "x-amz-date",
			"x-amz-algorithm", "x-amz-credential", "x-amz-signature", "x-amz-signedheaders", "x-amz-content-sha256", "x-amz-expires"));
	// headers outside x-amz-* that can be signed
	private static final Set<String> PRESIGN_ALLOWED_HEADERS = new HashSet<>(
			java.util.Arrays.asList("content-type", "content-md5", "content-encoding", "content-disposition", "content-language", "cache-control", "expires"));

	/**
	 * validates the request headers to sign into a presigned URL and adds the canned ACL as x-amz-acl.
	 * Names are compared case insensitive and returned in lower case. A header that is also set with
	 * its dedicated argument (type, checksum, sseAlgorithm, acl) must have the same value, it is then
	 * not added a second time.
	 * 
	 * @return the headers to sign or null if there are none
	 */
	static Map<String, String> toSignedRequestHeaders(Struct requestHeaders, Object acl, String contentType, String checksum, String sseAlgorithm) throws S3Exception {
		Map<String, String> result = null;
		if (requestHeaders != null && !requestHeaders.isEmpty()) {
			Cast caster = CFMLEngineFactory.getInstance().getCastUtil();
			result = new LinkedHashMap<>();
			Iterator<Entry<Key, Object>> it = requestHeaders.entryIterator();
			Entry<Key, Object> e;
			String name, value;
			while (it.hasNext()) {
				e = it.next();
				name = e.getKey().getString().trim().toLowerCase();
				if (PRESIGN_RESERVED_HEADERS.contains(name)) throw new S3Exception("the header [" + name + "] can not be signed into a presigned URL, it is set by the signature itself");
				if (!name.startsWith("x-amz-") && !PRESIGN_ALLOWED_HEADERS.contains(name)) throw new S3Exception(
						"the header [" + name + "] can not be signed into a presigned URL, valid are x-amz-* headers and [Content-Type, Content-MD5, Content-Encoding, Content-Disposition, Content-Language, Cache-Control, Expires]");
				value = caster.toString(e.getValue(), null);
				if (value == null) throw new S3Exception("the value of the header [" + name + "] must be a string");
				value = value.trim();
				if (value.isEmpty()) throw new S3Exception("the value of the header [" + name + "] is empty");
				checkHeaderValue(name, value);
				if (result.containsKey(name)) throw new S3Exception("the header [" + name + "] is defined more than once");
				result.put(name, value);
			}
		}

		// canned ACL shortcut
		if (acl != null && !(acl instanceof String && Util.isEmpty((String) acl, true))) {
			CFMLEngine eng = CFMLEngineFactory.getInstance();
			if (!eng.getDecisionUtil().isSimpleValue(acl)) throw new S3Exception("the argument acl of a presigned URL must be a canned ACL [" + CANNED_ACL_LIST
					+ "], a presigned URL can not carry grants, set them with s3SetACL after the upload");
			String aclValue = toACL(eng.getCastUtil().toString(acl, "")).toString();
			if (result == null) result = new LinkedHashMap<>();
			String existing = result.get("x-amz-acl");
			if (existing != null && !existing.equalsIgnoreCase(aclValue))
				throw new S3Exception("the argument acl [" + aclValue + "] and the header [x-amz-acl] [" + existing + "] have different values");
			result.put("x-amz-acl", aclValue);
		}
		if (result == null) return null;

		// conflicts with the dedicated arguments: the same value is fine (the header is then set by the argument), a different value
		// is an error
		dedupe(result, "content-type", contentType, "type", false);
		dedupe(result, "content-md5", checksum, "checksum", false);
		if (!Util.isEmpty(sseAlgorithm, true)) {
			String alg = sseAlgorithm.trim().equalsIgnoreCase("KMS") ? "aws:kms" : sseAlgorithm.trim();
			dedupe(result, "x-amz-server-side-encryption", alg, "sseAlgorithm", true);
		}
		return result.isEmpty() ? null : result;
	}

	private static void dedupe(Map<String, String> headers, String name, String argValue, String argName, boolean remove) throws S3Exception {
		if (Util.isEmpty(argValue, true)) return;
		String value = headers.get(name);
		if (value == null) return;
		if (!value.equalsIgnoreCase(argValue.trim()))
			throw new S3Exception("the argument " + argName + " [" + argValue.trim() + "] and the header [" + name + "] [" + value + "] have different values");
		// Content-Type stays a signed header, the argument type may turn into a response-content-type override (see above)
		if (remove || !"content-type".equals(name)) headers.remove(name);
	}

	private static void checkHeaderValue(String name, String value) throws S3Exception {
		boolean meta = name.startsWith(USER_METADATA_PREFIX);
		char c;
		for (int i = 0; i < value.length(); i++) {
			c = value.charAt(i);
			if ((c < 0x20 && c != '\t') || c == 0x7f) throw new S3Exception("the value of the header [" + name + "] contains a control character (CR, LF, ...)");
			if (meta && c > 0x7e) throw new S3Exception("the value of the header [" + name + "] must only contain ASCII characters (S3 requirement for user metadata)");
		}
	}

	/**
	 * LDEV-7142: POST policy for a browser form upload
	 *
	 * @param bucketName bucket name used in the code (the bucket prefix/suffix of the region is added)
	 * @param objectName exact key, or null when keyPrefix is used
	 * @param keyPrefix prefix of the key, the browser sets the file name, or null
	 * @param expire expiration of the policy, null for 1 hour
	 * @param conditions conditions (acl, contentType, contentLengthRange, metadata, storageClass,
	 *            successActionStatus, successActionRedirect), can be null
	 * @return struct {url, fields, expiration}
	 */
	public Struct generatePostPolicy(String bucketName, String objectName, String keyPrefix, Date expire, Struct conditions) throws S3Exception {
		long now = System.currentTimeMillis();
		// validated before any request
		S3PostPolicy policy = S3PostPolicy.parse(objectName, keyPrefix, expire, conditions, now);
		String remote = improveBucketName(rb(bucketName));
		String region = postPolicyRegion(remote);
		String url = postPolicyURL(remote, region);

		AwsCredentials credentials;
		AmazonS3Client client = getAmazonS3(remote, region);
		try {
			credentials = client.getCredentials();
		}
		catch (SdkException ace) {
			// the message of the default chain names the options, it contains no secret
			S3Exception s3e = new S3Exception(ace.getMessage());
			s3e.initCause(ace);
			throw s3e;
		}
		finally {
			client.release();
		}
		if (log != null) log.debug("S3", "generate POST policy for [" + remote + "/" + policy.describeKey() + "] region [" + region + "]");
		return policy.sign(remote, region, url, credentials, now);
	}

	/**
	 * the region of the credential scope of a POST policy: for a custom host the configured region (or
	 * us-east-1), for AWS the cached region of the bucket, the configured region, the region lookup
	 */
	private String postPolicyRegion(String remoteBucket) throws S3Exception {
		if (isCustomEndpoint(host)) return Util.isEmpty(defaultRegion, true) ? "us-east-1" : defaultRegion;
		Region r = cache.bucketRegions.get(remoteBucket);
		if (r != null && r != RegionFactory.ERROR) return toString(r);
		if (!Util.isEmpty(defaultRegion, true)) return defaultRegion;
		r = getBucketRegionRaw(remoteBucket, true);
		return r == null ? "us-east-1" : toString(r);
	}

	/**
	 * the form action of a POST policy: AWS https://bucket.s3.region.amazonaws.com/ (path style with a
	 * dot in the bucket name or pathStyleAccess), a custom host scheme://host/bucket/
	 */
	private String postPolicyURL(String remoteBucket, String region) throws S3Exception {
		String scheme = Boolean.FALSE.equals(ssl) ? "http" : "https";
		if (isCustomEndpoint(host)) {
			String h = host.trim();
			String lc = h.toLowerCase();
			if (lc.startsWith("http://")) {
				scheme = "http";
				h = h.substring(7);
			}
			else if (lc.startsWith("https://")) {
				scheme = "https";
				h = h.substring(8);
			}
			while (h.endsWith("/"))
				h = h.substring(0, h.length() - 1);
			return scheme + "://" + h + "/" + remoteBucket + "/";
		}
		String domain = toHostData(DEFAULT_HOST).domain;
		if (remoteBucket.indexOf('.') != -1 || Boolean.TRUE.equals(pathStyleAccess)) {
			return scheme + "://s3." + region + "." + domain + "/" + remoteBucket + "/";
		}
		return scheme + "://" + remoteBucket + ".s3." + region + "." + domain + "/";
	}

	private static boolean isResponseHeaderOverride(String lcName) {
		return RESPONSE_HEADER_CACHE_CONTROL.equals(lcName) || RESPONSE_HEADER_CONTENT_DISPOSITION.equals(lcName)
				|| RESPONSE_HEADER_CONTENT_ENCODING.equals(lcName) || RESPONSE_HEADER_CONTENT_LANGUAGE.equals(lcName)
				|| RESPONSE_HEADER_CONTENT_TYPE.equals(lcName) || RESPONSE_HEADER_EXPIRES.equals(lcName);
	}

	public String generateURIRaw(String bucketName, String objectName, short uriStyle, boolean secure) throws S3Exception {
		return generateURIRaw(bucketName, objectName, uriStyle, secure, null, false);
	}

	/**
	 * The URL of an object. Without location and encode the result is the same as it always was, the
	 * new behaviour only applies when asked for (location, encode) or where the result was an
	 * exception before (a host that does not start with "s3.", a bucket that could not be looked up).
	 *
	 * @param bucketName name of the bucket on S3
	 * @param location region of the call, when set no request is sent to look up the region, can be
	 *            null
	 * @param encode encode the object name for the URL (per path segment, RFC 3986)
	 */
	public String generateURIRaw(String bucketName, String objectName, short uriStyle, boolean secure, String location, boolean encode) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName, false);

		if (URI_STYLE_S3 == uriStyle) {
			// pattern S3://bucket-name/key-name
			return new StringBuilder().append("s3://").append(bucketName).append('/').append(objectName).toString();
		}
		if (URI_STYLE_ARN == uriStyle) {
			// pattern arn:aws:s3:::bucket_name/key_name
			return new StringBuilder().append("arn:aws:s3:::").append(bucketName).append('/').append(objectName).toString();
		}
		if (URI_STYLE_VIRTUAL_HOST != uriStyle && URI_STYLE_PATH != uriStyle) {
			throw new S3Exception("invalid URI Style definition.");
		}

		String key = encode ? encodeObjectName(objectName) : objectName;
		String host = getHost();

		// a host that does not start with "s3." (MinIO, R2, ...), this was an exception before: path style
		// with the host as is, no request
		if (!isS3StyleHost(host)) {
			StringBuilder sb = new StringBuilder();
			String h = host.trim();
			while (h.endsWith("/"))
				h = h.substring(0, h.length() - 1);
			if (h.indexOf("://") == -1) sb.append(secure && !Boolean.FALSE.equals(ssl) ? "https://" : "http://");
			return sb.append(h).append('/').append(bucketName).append('/').append(key).toString();
		}

		HostData hd = toHostData(host);
		String region = resolveURIRegion(bucketName, location);

		if (URI_STYLE_VIRTUAL_HOST == uriStyle) {
			// pattern https://bucket-name.s3.Region.amazonaws.com/key-name
			// example https://my-bucket.s3.us-west-2.amazonaws.com/puppy.png
			return new StringBuilder().append(secure ? "https://" : "http://").append(bucketName).append(".s3.").append(region).append('.').append(hd.domain).append('/')
					.append(key).toString();
		}
		// pattern https://s3.Region.amazonaws.com/bucket-name/key-name
		// example https://s3.us-west-2.amazonaws.com/mybucket/puppy.jpg
		return new StringBuilder().append(secure ? "https://" : "http://").append("s3.").append(region).append('.').append(hd.domain).append('/').append(bucketName).append('/')
				.append(key).toString();
	}

	/**
	 * the region for a URL: the explicit location (no request), else the region of the bucket (lookup,
	 * as always), when that lookup fails (before: an exception) the region of the mapping or the default
	 * region of the configuration
	 */
	private String resolveURIRegion(String bucketName, String location) throws S3Exception {
		if (!Util.isEmpty(location, true)) {
			try {
				return toString(RegionFactory.getInstance(location.trim()));
			}
			catch (S3Exception e) {
				return location.trim().toLowerCase();
			}
		}
		S3Info info;
		S3Exception error = null;
		try {
			info = getRaw(bucketName);
		}
		catch (S3Exception e) {
			info = null;
			error = e;
		}
		catch (SdkException ace) {
			// the host can not be reached (unknown host, timeout, ...)
			info = null;
			error = new S3Exception(ace.getMessage());
			error.initCause(ace);
		}
		if (info != null) return toString(info.getRegion());

		String fallback = bucketSuffix.getRegion();
		if (Util.isEmpty(fallback, true)) fallback = defaultRegion;
		if (!Util.isEmpty(fallback, true)) return fallback;
		if (error != null) throw error;
		throw new S3Exception("no accesible bucket with name [" + bucketName + "] ");
	}

	/** true for hosts like s3.amazonaws.com or s3.eu-central-1.wasabisys.com */
	private static boolean isS3StyleHost(String host) {
		return host != null && host.length() > 3 && host.substring(0, 3).equalsIgnoreCase("s3.") && host.indexOf('.', 3) != -1;
	}

	/**
	 * encodes an object name for the path of a URL: every segment (between the slashes) is percent
	 * encoded as UTF-8 (RFC 3986, a space is %20), the slashes stay
	 */
	public static String encodeObjectName(String objectName) {
		if (Util.isEmpty(objectName)) return objectName;
		StringBuilder sb = new StringBuilder(objectName.length() + 16);
		byte[] bytes = objectName.getBytes(java.nio.charset.StandardCharsets.UTF_8);
		for (byte b: bytes) {
			int c = b & 0xFF;
			if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '.' || c == '_' || c == '~' || c == '/') {
				sb.append((char) c);
			}
			else {
				sb.append('%').append(HEX[c >> 4]).append(HEX[c & 0x0F]);
			}
		}
		return sb.toString();
	}

	private static final char[] HEX = "0123456789ABCDEF".toCharArray();

	// https://s3.eu-central-1.wasabisys.com/lucee-ldev0359-43d24e88acb9b5048097f8961fc5b23c/a
	public List<S3Info> listRaw(boolean recursive, boolean listPseudoFolder) throws S3Exception {
		AmazonS3Client client = null;
		try {
			// no cache for buckets
			if (cache.buckets == null || !isFresh(cache.buckets.cachedAt)) {
				client = getAmazonS3(null, null);

				ListBucketsResponse s3buckets = client.listBuckets();
				if (log != null) log.debug("S3", "list buckets (recursive:" + recursive + ";listPseudoFolder:" + listPseudoFolder + ")");
				long now = System.currentTimeMillis();
				cache.buckets = new ValidUntilMap<S3BucketWrapper>(now);
				for (Bucket s3b: s3buckets.buckets()) {
					cache.buckets.put(s3b.name(), new S3BucketWrapper(this, s3b, s3buckets.owner(), now, log));
				}
			}

			List<S3Info> list = new ArrayList<S3Info>();
			Iterator<S3BucketWrapper> it = cache.buckets.values().iterator();
			S3Info info;
			while (it.hasNext()) {
				info = it.next();
				list.add(info);
				if (recursive) {
					Iterator<S3Info> iit = listRaw(info.getBucketName(), "", recursive, listPseudoFolder, true, false, null).iterator();
					while (iit.hasNext()) {
						list.add(iit.next());
					}
				}
			}
			return list;
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			if (client != null) client.release();
		}
	}

	public List<ResponseInputStream<GetObjectResponse>> listObjectsRaw(String bucketName) throws S3Exception {
		AmazonS3Client client = getAmazonS3(bucketName, null);
		List<ResponseInputStream<GetObjectResponse>> list = new ArrayList<>();
		try {

			ListObjectsV2Request.Builder lor = ListObjectsV2Request.builder().bucket(bucketName).maxKeys(2).fetchOwner(true);
			ListObjectsV2Response objects = listObjects(client, lor);
			int sum = 0;
			while (true) {
				List<S3Object> summeries = objects.contents();
				sum += summeries.size();
				if (sum >= warnThreshold) logThreshold(sum, bucketName);
				for (S3Object summary: summeries) {
					if (log != null) log.debug("S3", "get [" + bucketName + "/" + summary.key() + "]");
					GetObjectRequest gor = GetObjectRequest.builder().bucket(bucketName).key(summary.key()).overrideConfiguration(ovr()).build();
					list.add(client.call(c -> c.getObject(gor)));
				}
				if (!Boolean.TRUE.equals(objects.isTruncated())) break;
				objects = listObjects(client, lor.continuationToken(objects.nextContinuationToken()));
			}
			if (log != null) log.debug("S3", "list objects (" + sum + ") for [" + bucketName + "/" + "]");
			return list;
		}
		catch (AwsServiceException ase) {
			S3Util.closeS3Objects(list);
			throw toS3Exception(ase);
		}
		catch (RuntimeException re) {
			S3Util.closeS3Objects(list);
			throw re;
		}
		finally {
			client.release();
		}
	}

	private void logThreshold(int sum, String endpoint) {
		String msg = "High volume of records (" + sum + ") encountered while listing objects in S3 bucket [" + endpoint + "].";
		if (log == null) {
			System.err.println(msg);
		}
		else {
			log.log(sum >= errorThreshold ? Log.LEVEL_ERROR : Log.LEVEL_WARN, "S3", msg, createThrow(msg));
		}
	}

	private Throwable createThrow(String message) {
		return new Exception(message);
	}

	public Query listBucketsAsQuery() throws S3Exception, PageException {
		AmazonS3Client client = getAmazonS3(null, null);
		try {
			CFMLEngine eng = CFMLEngineFactory.getInstance();
			Creation creator = eng.getCreationUtil();

			final Key nameKey = creator.createKey("name");
			final Key size = creator.createKey("size");
			final Key lastModified = creator.createKey("lastModified");
			final Key ownerKey = creator.createKey("owner");
			Query qry = eng.getCreationUtil().createQuery(new Key[] { nameKey, ownerKey, lastModified }, 0, "buckets");

			ListBucketsResponse listBuckets = client.listBuckets();
			if (!listBuckets.buckets().isEmpty()) {
				int row;
				Owner owner = listBuckets.owner();
				for (Bucket b: listBuckets.buckets()) {
					if (b == null) continue;
					String name = toLogicalBucket(b.name());
					if (name == null) continue;
					row = qry.addRow();
					qry.setAt(nameKey, row, name);
					if (owner != null) qry.setAt(ownerKey, row, owner.displayName());
					qry.setAt(lastModified, row, toDate(b.creationDate()));
				}
			}

			return qry;
		}
		catch (AwsServiceException ase) {
			throw toS3Exception(ase);
		}
		finally {
			client.release();
		}
	}

	public Query listObjectsAsQueryRaw(String bucketName, int maxKeys, ListListener listener) throws S3Exception, PageException {
		return listObjectsAsQueryRaw(bucketName, maxKeys, listener, null, null, 0, null);
	}

	/**
	 * @param maxKeys size of a page, between 1 and 1000
	 * @param delimiter if set, the keys are grouped at the first occurrence of the delimiter (after the
	 *            start of the key); a group is returned as a row with isPrefix=true
	 * @param startAfter if set, only keys that come after this key are listed
	 * @param maxResults maximal number of rows (objects and prefixes) to return, 0 for no limit
	 * @param prefix only list objects whose key starts with this prefix, evaluated by S3 itself
	 *            (LDEV-5170). null or an empty string lists the whole bucket.
	 */
	public Query listObjectsAsQueryRaw(String bucketName, int maxKeys, ListListener listener, String delimiter, String startAfter, long maxResults, String prefix)
			throws S3Exception, PageException {
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			CFMLEngine eng = CFMLEngineFactory.getInstance();
			Creation creator = eng.getCreationUtil();

			final Key objectName = creator.createKey("objectName");
			final Key size = creator.createKey("size");
			final Key lastModified = creator.createKey("lastModified");
			final Key owner = creator.createKey("owner");
			final Key eTag = creator.createKey("eTag");
			final Key storageClass = creator.createKey("storageClass");
			final Key isPrefix = creator.createKey("isPrefix");
			final Key[] columns = new Key[] { objectName, size, lastModified, owner, eTag, storageClass, isPrefix };
			Query qry = listener == null ? eng.getCreationUtil().createQuery(columns, 0, "buckets") : null;
			ListObjectsV2Request.Builder lor = ListObjectsV2Request.builder().bucket(bucketName).fetchOwner(true);
			if (!Util.isEmpty(prefix)) lor.prefix(prefix);

			if (maxKeys < 1 || maxKeys > 1000) throw new S3Exception("invalid maxKeys [" + maxKeys + "] must be an number between 1 and 1000");
			if (maxResults < 0) throw new S3Exception("invalid maxResults [" + maxResults + "] must be a number of 0 or more");
			// no need to ask for more than we want to return
			lor.maxKeys(maxResults > 0 && maxResults < maxKeys ? (int) maxResults : maxKeys);
			if (!Util.isEmpty(delimiter)) lor.delimiter(delimiter);
			if (!Util.isEmpty(startAfter)) lor.startAfter(startAfter);
			ListObjectsV2Response objects = listObjects(client, lor);
			{
				int row, sum = 0;
				long remaining = maxResults > 0 ? maxResults : Long.MAX_VALUE;
				List<S3Object> summeries;
				List<CommonPrefix> prefixes;
				Owner o;
				while (true) {
					summeries = objects.contents();
					prefixes = objects.commonPrefixes();
					if (listener != null) qry = eng.getCreationUtil().createQuery(columns, 0, "buckets");

					// objects and common prefixes of a page are returned separately by S3, add them in the order of the keys
					int io = 0, ip = 0;
					S3Object summary;
					while (remaining > 0 && (io < summeries.size() || ip < prefixes.size())) {
						summary = io < summeries.size() ? summeries.get(io) : null;
						if (summary == null || (ip < prefixes.size() && prefixes.get(ip).prefix().compareTo(summary.key()) < 0)) {
							row = qry.addRow();
							qry.setAt(objectName, row, prefixes.get(ip++).prefix());
							qry.setAt(isPrefix, row, Boolean.TRUE);
						}
						else {
							io++;
							row = qry.addRow();
							qry.setAt(objectName, row, summary.key());
							qry.setAt(lastModified, row, toDate(summary.lastModified()));
							qry.setAt(size, row, summary.size() == null ? 0L : summary.size().longValue());
							o = summary.owner();
							if (o != null) qry.setAt(owner, row, o.displayName());
							qry.setAt(eTag, row, removeQuotes(summary.eTag()));
							qry.setAt(storageClass, row, summary.storageClassAsString());
							qry.setAt(isPrefix, row, Boolean.FALSE);
						}
						remaining--;
					}
					sum += qry.getRecordcount();
					if (sum >= warnThreshold) logThreshold(sum, bucketName);

					if (Boolean.TRUE.equals(objects.isTruncated()) && remaining > 0) {
						if (listener != null && !listener.invoke(qry)) break;
						objects = listObjects(client, lor.continuationToken(objects.nextContinuationToken()));
					}
					else {
						if (listener != null) listener.invoke(qry);
						break;
					}
				}
				if (log != null) log.debug("S3", "list objects as query (" + sum + ") for [" + bucketName + "/" + (Util.isEmpty(prefix) ? "" : prefix) + "]");
			}
			return listener == null ? qry : null;
		}
		catch (AwsServiceException ase) {
			throw toS3Exception(ase);
		}
		finally {
			client.release();
		}
	}

	private void add(Map<String, S3Info> map, S3Info info, String prefix, boolean recursive, boolean addPseudoEntries, boolean onlyChildren) throws S3Exception {
		String nameFile = improveObjectName(info.getObjectName(), false);
		int index, last = 0;
		ParentObject tmp;
		String objName;
		S3Info existing;

		if (addPseudoEntries) {
			while ((index = nameFile.indexOf('/', last)) != -1) {
				tmp = new ParentObject(this, nameFile.substring(0, index + 1), info, log);
				if (doAdd(tmp, prefix, recursive, onlyChildren)) {
					objName = improveObjectName(tmp.getObjectName(), false);
					existing = map.get(objName);
					if (existing == null) {
						map.put(objName, tmp);
					}
				}
				last = index + 1;
			}
		}

		if (doAdd(info, prefix, recursive, onlyChildren)) {
			objName = improveObjectName(info.getObjectName(), false);
			existing = map.get(objName);
			if (existing == null || existing instanceof ParentObject) map.put(objName, info);
		}
	}

	private boolean doAdd(S3Info info, String prefix, boolean recursive, boolean onlyChildren) throws S3Exception {
		prefix = improveObjectName(prefix, false);
		String name = improveObjectName(info.getObjectName(), false);

		// no parents
		if (prefix.length() > name.length()) return false;

		// only children
		if (onlyChildren && prefix.equals(name)) return false;

		// no grand ... children
		if (!recursive && !isDirectKid(info.getObjectName(), prefix)) return false;

		return true;
	}

	private static boolean isDirectKid(String name, String prefix) throws S3Exception {
		if (prefix == null) prefix = "";
		if (name == null) name = "";
		prefix = prefix.length() == 0 ? "" : improveObjectName(prefix, true);
		if (prefix.equals(improveObjectName(name, true))) return true;
		String sub = improveObjectName(name.substring(prefix.length()), false);
		return sub.indexOf('/') == -1;
	}

	/**
	 * list all allements in a specific bucket
	 * 
	 * @param bucketName name of the bucket
	 * @param recursive show all objects (recursive==true) or direct kids
	 * @param listPseudoFolder if recursive false also list the "folder" of objects with sub folders
	 * @return
	 * @throws S3Exception
	 * 
	 *             public List<S3Info> listRaw(String bucketName, boolean recursive, boolean
	 *             listPseudoFolder) throws S3Exception { return listRaw(bucketName, "", recursive,
	 *             listPseudoFolder); }
	 */
	public List<S3Info> listRaw(String bucketName, final String objectName, boolean recursive, boolean listPseudoFolder, boolean onlyChildren, boolean noCache,
			S3InfoListener listener) throws S3Exception {
		bucketName = improveBucketName(bucketName);

		try {
			String key = toKey(bucketName, objectName);
			String nameDir = improveObjectName(objectName, true);
			String nameFile = improveObjectName(objectName, false);
			boolean hasObjName = !Util.isEmpty(objectName);

			// not cached
			ValidUntilMap<S3Info> _list = cacheTimeout <= 0 || noCache || listener != null ? null : cache.objects.get(key);
			if (_list == null || !isFresh(_list.cachedAt)) {
				long cachedAt = System.currentTimeMillis();
				_list = new ValidUntilMap<S3Info>(cachedAt);

				// we don't cache when listener is used because never all records are loaded
				if (listener != null) cache.objects.put(key, _list);

				// add bucket
				if (!hasObjName && !onlyChildren) {
					outer: while (true) {
						AmazonS3Client client = getAmazonS3(null, null);
						try {
							if (log != null) log.debug("S3", "list buckets ");
							ListBucketsResponse buckets = client.listBuckets();
							for (Bucket b: buckets.buckets()) {
								// TOD is there a more direct way?
								if (b.name().equals(bucketName)) {
									_list.put("", new S3BucketWrapper(this, b, buckets.owner(), cachedAt, log));
									break outer;
								}
							}
						}
						finally {
							client.release();
						}
						throw new S3Exception("could not find bucket [" + bucketName + "]");// should never happen!
					}
				}
				AmazonS3Client client = getAmazonS3(bucketName, null);
				ListObjectsV2Request.Builder lor = ListObjectsV2Request.builder().bucket(bucketName).fetchOwner(true);
				if (hasObjName) lor.prefix(nameFile);
				ListObjectsV2Response list = listObjects(client, lor);
				try {
					{
						int sum = 0;
						while (true) {
							List<S3Object> kids = list.contents();
							sum += kids.size();
							if (sum >= warnThreshold) logThreshold(sum, bucketName + "/" + nameFile);
							StorageObjectWrapper tmp;
							String name;
							for (S3Object kid: kids) {
								name = kid.key();
								tmp = new StorageObjectWrapper(this, bucketName, kid, cachedAt, log);
								if (!hasObjName || name.equals(nameFile) || name.startsWith(nameDir)) _list.put(kid.key(), tmp);
								cache.exists.put(toKey(bucketName, name), tmp);
								cache.harakiri.touch();
								int index;
								while ((index = name.lastIndexOf('/')) != -1) {
									name = name.substring(0, index);
									cache.exists.put(toKey(bucketName, name), new ParentObject(this, bucketName, name, cachedAt, log));
									cache.harakiri.touch();
								}
							}

							if (listener != null) {
								listener.invoke(improveResult(_list, bucketName, objectName, recursive, listPseudoFolder, onlyChildren, noCache));
								_list.clear();
							}

							if (Boolean.TRUE.equals(list.isTruncated())) {
								list = listObjects(client, lor.continuationToken(list.nextContinuationToken()));
							}
							else {
								break;
							}
						}
						if (log != null) log.debug("S3", "list objects (" + sum + ") for [" + bucketName + "/" + nameFile + "]");
					}
				}
				finally {
					client.release();
				}
			}
			if (listener != null) return null;
			return improveResult(_list, bucketName, objectName, recursive, listPseudoFolder, onlyChildren, noCache);
		}
		catch (AwsServiceException ase) {
			throw toS3Exception(ase);
		}
	}

	private List<S3Info> improveResult(ValidUntilMap<S3Info> objects, String bucketName, String objectName, boolean recursive, boolean listPseudoFolder, boolean onlyChildren,
			boolean noCache) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		Iterator<S3Info> it = objects.values().iterator();
		Map<String, S3Info> map = new LinkedHashMap<String, S3Info>();
		S3Info info;
		while (it.hasNext()) {
			info = it.next();
			add(map, info, objectName, recursive, listPseudoFolder, onlyChildren);
		}
		Iterator<S3Info> iit = map.values().iterator();
		List<S3Info> list = new ArrayList<S3Info>();
		while (iit.hasNext()) {
			list.add(iit.next());
		}
		return list;
	}


	private String toKey(String bucketName, String objectName) throws S3Exception {
		if (objectName == null) objectName = "";
		return improveBucketName(bucketName) + ":" + improveObjectName(objectName, false);
	}

	private boolean existsRaw(String bucketName, boolean defaultValue) throws S3Exception {
		try {
			return existsRaw(bucketName);
		}
		catch (Exception e) {
			return defaultValue;
		}
	}

	public boolean existsRaw(String bucketName) throws S3Exception {
		bucketName = improveBucketName(bucketName);

		// this will load it and cache if necessary
		try {
			return getRaw(bucketName) != null;
		}
		catch (S3Exception s3e) {
			if (isAccessDenied(s3e)) return existsNotTouchBucketItself(bucketName);
			throw s3e;
		}
		// getS3Service().doesBucketExistV2(bucketName);
	}

	private boolean isAccessDenied(S3Exception s3e) {
		String msg = s3e.getMessage();
		if (msg != null) { // i do not like that a lot, but the class of the exception is generic
			msg = msg.toLowerCase();
			if (msg.contains("access") && msg.contains("denied")) { // let's try to get the bucket in a different way
				return true;
			}
		}
		return false;
	}

	private boolean existsNotTouchBucketItself(String bucketName) throws S3Exception {

		long now = System.currentTimeMillis();
		if (cache.existBuckets != null) {
			S3BucketExists info = cache.existBuckets.get(bucketName);
			if (info != null) {
				if (isFresh(info.cachedAt)) {
					return info.exists;
				}
				else cache.existBuckets.remove(bucketName);
			}
		}
		else cache.existBuckets = new ConcurrentHashMap<String, S3BucketExists>();
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try { // delete the content of the bucket
				// in case bucket does not exist, it will throw an error
			listObjects(client, ListObjectsV2Request.builder().bucket(bucketName).prefix("sadasdsadasdasasdasd"));
			if (log != null) log.debug("S3", "list objects  for [" + bucketName + "/sadasdsadasdasasdasd]");
			cache.existBuckets.put(bucketName, new S3BucketExists(bucketName, now, true));
			return true;
		}
		catch (AwsServiceException se) {
			if ("NoSuchBucket".equals(errorCode(se))) {
				cache.existBuckets.put(bucketName, new S3BucketExists(bucketName, now, false));
				return false;
			}
			throw toS3Exception(se);
		}
		finally {
			client.release();
		}
	}

	public boolean isDirectoryRaw(String bucketName, String objectName) throws S3Exception {
		if (log != null) log.debug("S3", "is directory? [" + bucketName + "/" + objectName + "]");
		return is(bucketName, objectName, CHECK_IS_DIR);
	}

	public boolean isFileRaw(String bucketName, String objectName) throws S3Exception {
		if (log != null) log.debug("S3", "is file? [" + bucketName + "/" + objectName + "]");
		return is(bucketName, objectName, CHECK_IS_FILE);
	}

	public boolean existsRaw(String bucketName, String objectName) throws S3Exception {
		if (log != null) log.debug("S3", "exists? [" + bucketName + "/" + objectName + "]");
		return is(bucketName, objectName, CHECK_EXISTS);
	}

	private boolean is(String bucketName, String objectName, short type) throws S3Exception {
		if (Util.isEmpty(objectName)) return type != CHECK_IS_FILE ? existsRaw(bucketName) : false; // bucket is always a directory
		S3Info info = getRaw(bucketName, objectName);
		if (info == null || !info.exists()) return false;
		if (CHECK_IS_DIR == type) return info.isDirectory();
		if (CHECK_IS_FILE == type) return info.isFile();
		return info.exists();
	}

	public String getContentTypeRaw(String bucketName, String objectName) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			if (log != null) log.debug("S3", "get meta data [" + bucketName + "/" + objectName + "]");
			return headObject(client, bucketName, objectName, null).contentType();
		}
		finally {
			client.release();
		}
	}

	public S3Info getRaw(String bucketName, final String objectName) throws S3Exception {
		if (Util.isEmpty(objectName)) {
			return getRaw(bucketName);
		}
		bucketName = improveBucketName(bucketName);
		String nameFile = improveObjectName(objectName, false);
		String nameDir = improveObjectName(objectName, true);

		// cache
		S3Info info = cacheTimeout <= 0 ? null : cache.exists.get(toKey(bucketName, nameFile));
		if (info != null && isFresh(info.cachedAt())) {
			if (info instanceof NotExisting) {
				return null;
			}
			return info;
		}
		info = null;

		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			long cachedAt = System.currentTimeMillis();
			ListObjectsV2Response objects = null;
			try {
				ListObjectsV2Request.Builder lor = ListObjectsV2Request.builder().bucket(bucketName).prefix(nameFile).maxKeys(100).fetchOwner(true);

				if (log != null) log.debug("S3", "list objects (max:100)  for [" + bucketName + "/" + nameFile + "]");
				objects = listObjects(client, lor);
			}
			catch (Exception e) {
				if (e instanceof AwsServiceException) {
					AwsServiceException ase = (AwsServiceException) e;
					if ("NoSuchBucket".equals(errorCode(ase)) || ase.statusCode() == 404) return null;
				}
				// LDEV-6680 any other problem (pool timeout, no response, ...) does not mean the object is missing,
				// so we do not answer "does not exist" and we never cache it as NotExisting
				if (log != null) log.error("s3", e);
				throw toS3Exception(e);
			}

			/* Recursively delete all the objects inside given bucket */
			if (objects == null || objects.contents().isEmpty()) {
				cache.exists.put(toKey(bucketName, objectName), new NotExisting(bucketName, objectName, cachedAt, log)); // we do not return this, we just store it to cache that
																															// it
				// does
				return null;
			}

			String targetName;
			S3Object stoObj = null;
			int count = 0;
			// while (true) {
			for (S3Object summary: objects.contents()) {
				count++;
				// direct match
				targetName = summary.key();
				if (nameFile.equals(targetName) || nameDir.equals(targetName)) {
					cache.exists.put(toKey(bucketName, nameFile), info = new StorageObjectWrapper(this, bucketName, stoObj = summary, cachedAt, log));
					cache.harakiri.touch();
				}
				// pseudo directory (only when there is no exact key match for the requested path)
				else if (nameDir.length() < targetName.length() && targetName.startsWith(nameDir)) {
					cache.exists.put(toKey(bucketName, nameFile), info = new ParentObject(this, bucketName, nameDir, cachedAt, log));
					cache.harakiri.touch();
				}

				// set the value to exist when not a match
				if (stoObj != summary) {
					cache.exists.put(toKey(bucketName, summary.key()), new StorageObjectWrapper(this, bucketName, summary, cachedAt, log));
					cache.harakiri.touch();
				}
				// set all the parents when not exist
				// TODO handle that also a file with that name can exist at the same time
				String parent = nameFile;
				int index;
				while ((index = parent.lastIndexOf('/')) != -1) {
					parent = parent.substring(0, index);
					cache.exists.put(toKey(bucketName, parent), new ParentObject(this, bucketName, parent, cachedAt, log));
					cache.harakiri.touch();
				}

			}

			/*
			 * if ( objects.isTruncated()) { objects = s.listNextBatchOfObjects(objects); } else { break; }
			 */
			// }
			if (info == null) {
				cache.exists.put(toKey(bucketName, objectName), new NotExisting(bucketName, objectName, cachedAt, log) // we do not return this, we just store it to cache that it
																															// does
				// not exis
				);
				cache.harakiri.touch();
			}
			return info;
		}
		catch (AwsServiceException ase) {
			throw toS3Exception(ase);
		}
		finally {
			client.release();
		}
	}

	public S3BucketWrapper getRaw(String bucketName) throws S3Exception {
		bucketName = improveBucketName(bucketName);

		// buckets cache
		S3BucketWrapper info = null;
		if (cache.buckets != null && cacheTimeout > 0) {
			info = cache.buckets.get(bucketName);
			if (info != null && isFresh(info.cachedAt())) return info;
		}

		// this will load it and cache if necessary
		List<S3Info> list = listRaw(false, false);
		Iterator<S3Info> it = list.iterator();
		while (it.hasNext()) {
			info = (S3BucketWrapper) it.next();
			if (info.getBucketName().equals(bucketName)) return info;
		}
		return null;
	}

	public void deleteRaw(String bucketName, boolean force) throws S3Exception {
		deleteRaw(bucketName, force, false);
	}

	/**
	 * @param ignoreMissing if true, a bucket that does not exist is not an error
	 */
	public void deleteRaw(String bucketName, boolean force, boolean ignoreMissing) throws S3Exception {
		// org.lucee.extension.resource.s3.model.AmazonS3Exception: The bucket you tried to delete is not empty

		bucketName = improveBucketName(bucketName);

		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			if (force) {
				clearRaw(bucketName, 0);
				deleteBucket(client, bucketName);
				if (log != null) log.debug("S3", "deleted bucket [" + bucketName + "]");
			}
			else {
				deleteBucket(client, bucketName);
				flushExists(bucketName, true);
				if (log != null) log.debug("S3", "deleted bucket [" + bucketName + "]");
			}

		}
		catch (AwsServiceException se) {
			if (ignoreMissing && "NoSuchBucket".equals(errorCode(se))) return;
			throw toS3Exception(se);
		}
		catch (S3Exception se) {
			// clear() reports the missing bucket as S3Exception
			if (ignoreMissing && "NoSuchBucket".equals(se.getErrorCode())) return;
			throw se;
		}
		finally {
			client.release();
		}
	}

	public void deleteRaw(String bucketName, String objectName, boolean force) throws S3Exception {
		deleteRaw(bucketName, objectName, force, false);
	}

	/**
	 * @param ignoreMissing if true, an object (or bucket) that does not exist is not an error, like the
	 *            DeleteObject operation of S3 itself
	 */
	public void deleteRaw(String bucketName, String objectName, boolean force, boolean ignoreMissing) throws S3Exception {
		if (Util.isEmpty(objectName, true)) {
			deleteRaw(bucketName, force, ignoreMissing);
			return;
		}
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);

		String nameFile = improveObjectName(objectName, false);
		String nameDir = improveObjectName(objectName, true);
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			boolean matchFile = false;
			boolean matchDir = false;
			boolean matchKids = false;
			ListObjectsV2Request.Builder lor = ListObjectsV2Request.builder().bucket(bucketName).prefix(nameFile);
			ListObjectsV2Response objects;
			try {
				objects = listObjects(client, lor);
			}
			catch (AwsServiceException ase) {
				if (ase.statusCode() != 403) throw ase;
				// not allowed to list the bucket (no s3:ListBucket): the exact key can still be deleted with
				// s3:DeleteObject only. The "is it a folder / is it empty" checks need the listing, so only the
				// key itself is deleted.
				if (log != null) log.debug("S3", "listing [" + bucketName + "/" + nameFile + "] is denied (" + errorCode(ase) + "), falling back to a DeleteObject for the exact key");
				deleteObject(client, bucketName, objectName, null);
				return;
			}
			List<ObjectIdentifier> matches = new ArrayList<>();
			if (objects != null) {
				int sum = 0;
				List<S3Object> summeries;
				while (true) {
					summeries = objects.contents();
					sum += summeries.size();
					if (sum >= warnThreshold) logThreshold(sum, bucketName + "/" + nameFile);
					for (S3Object summary: summeries) {
						if (summary.key().equals(nameFile)) {
							matchFile = true;
							matches.add(ObjectIdentifier.builder().key(summary.key()).build());
						}
						else if (summary.key().startsWith(nameDir)) {
							if (summary.key().length() == nameDir.length()) matchDir = true;
							else matchKids = true;
							matches.add(ObjectIdentifier.builder().key(summary.key()).build());
						}
					}
					if (Boolean.TRUE.equals(objects.isTruncated())) {
						objects = listObjects(client, lor.continuationToken(objects.nextContinuationToken()));
					}
					else {
						break;
					}
				}
				if (log != null) log.debug("S3", "list objects (" + sum + ") for [" + bucketName + "/" + nameFile + "]");
			}
			else {
				if (ignoreMissing) return;
				throw notFound("can't delete file/directory " + bucketName + "/" + objectName + ", file/directory does not exist", bucketName, objectName);
			}

			if (!force && matchKids) {
				throw new S3Exception("can't delete directory " + bucketName + "/" + objectName + ", directory is not empty");
			}

			if (matches.size() > 0) {
				// the keys are collected first (the "not empty" check above must pass before anything is deleted),
				// then deleted in requests of at most DELETE_BATCH_SIZE keys, the limit of DeleteObjects.
				// A batch that fails for some keys does not stop the other batches.
				S3DeleteResult result = new S3DeleteResult();
				try {
					deleteBatches(client, bucketName, matches, result);
				}
				finally {
					// clear cache, for every key, also the ones that failed (we do not know their state)
					if (matches.size() > DELETE_FLUSH_KEYS_MAX) flushExists(bucketName, false);
					else for (ObjectIdentifier kv: matches) {
						flushExists(bucketName, kv.key());
					}
					flushExists(bucketName, objectName);
				}
				if (log != null) log.debug("S3", "deleted " + result.getDeleted().size() + " of " + matches.size() + " objects in bucket [" + bucketName + "]");
				if (!result.getErrors().isEmpty()) throw toS3Exception(bucketName, objectName, result.getErrors());
				// we create parent because before it maybe was a pseudi dir
				createParentDirectory(bucketName, objectName, true);
			}
			else if (!ignoreMissing) throw notFound("can't delete file/directory " + bucketName + "/" + objectName + ", file/directory does not exist", bucketName, objectName);
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			flushExists(bucketName, objectName);
			client.release();
		}
	}

	private static final int DELETE_ERRORS_IN_MESSAGE = 5;

	private static S3Exception toS3Exception(String bucketName, String objectName, List<S3DeleteResult.Failure> errors) {
		StringBuilder sb = new StringBuilder("can't delete directory ").append(bucketName).append('/').append(objectName).append(", ").append(errors.size())
				.append(errors.size() == 1 ? " object" : " objects").append(" could not be deleted: ");
		int max = Math.min(DELETE_ERRORS_IN_MESSAGE, errors.size());
		for (int i = 0; i < max; i++) {
			S3DeleteResult.Failure f = errors.get(i);
			if (i > 0) sb.append(", ");
			sb.append('[').append(f.getKey()).append("] ").append(f.getCode());
			if (!Util.isEmpty(f.getMessage(), true)) sb.append(" (").append(f.getMessage()).append(')');
		}
		if (errors.size() > max) sb.append(", ...");
		S3Exception e = new S3Exception(sb.toString());
		S3DeleteResult.Failure first = errors.get(0);
		if (!Util.isEmpty(first.getCode(), true)) e.setErrorCode(first.getCode());
		e.setLocation(bucketName, first.getKey());
		return e;
	}

	/**
	 * Deletes the keys with the DeleteObjects operation, at most DELETE_BATCH_SIZE keys per request
	 * (quiet, so the response only contains the errors). Keys that can not be deleted are added to
	 * result.getErrors() and do not stop the remaining batches, all others are added to
	 * result.getDeleted(). Does not touch the cache.
	 * 
	 * @return the number of DeleteObjects requests sent
	 * @throws AwsServiceException if a request as a whole fails (for example access denied)
	 */
	private int deleteBatches(AmazonS3Client client, String bucketName, List<ObjectIdentifier> all, S3DeleteResult result) {
		int requests = 0;
		for (int from = 0; from < all.size(); from += DELETE_BATCH_SIZE) {
			List<ObjectIdentifier> batch = all.subList(from, Math.min(from + DELETE_BATCH_SIZE, all.size()));
			Set<String> failed = new HashSet<>();
			requests++;
			DeleteObjectsRequest req = DeleteObjectsRequest.builder().bucket(bucketName).delete(d -> d.objects(batch).quiet(true)).overrideConfiguration(ovr()).build();
			DeleteObjectsResponse rsp = client.call(c -> c.deleteObjects(req));
			// like SDK v1 the keys that could not be deleted are reported, the request itself did not fail
			if (!rsp.errors().isEmpty()) {
				for (S3Error de: rsp.errors()) {
					String key = improveObjectName(de.key());
					String versionId = Util.isEmpty(de.versionId(), true) ? null : de.versionId();
					// not every server reports the version id, if only one version of the key was requested we know it
					if (versionId == null) {
						int matches = 0;
						for (ObjectIdentifier kv: batch) {
							if (kv.key().equals(key)) {
								versionId = kv.versionId();
								matches++;
							}
						}
						if (matches != 1) versionId = null;
					}
					failed.add(deleteId(key, versionId));
					result.getErrors().add(new S3DeleteResult.Failure(key, versionId, de.code(), de.message()));
				}
			}
			for (ObjectIdentifier kv: batch) {
				if (!failed.contains(deleteId(kv.key(), kv.versionId()))) result.getDeleted().add(kv);
			}
		}
		if (log != null) log.debug("S3", "sent " + requests + " DeleteObjects requests for " + all.size() + " objects in bucket [" + bucketName + "]");
		return requests;
	}

	/**
	 * Deletes the given objects with the DeleteObjects operation, 1000 keys per request. The keys are
	 * the exact object names, there is no directory handling (to delete a "directory" with everything
	 * below it use the delete with a single object name). A key that does not exist counts as
	 * deleted. An object that can not be deleted does not stop the others, it is part of the result.
	 * 
	 * @param keys the objects to delete, a leading slash is removed and duplicates are ignored
	 * @return the deleted objects and the errors
	 * @throws S3Exception if the request as a whole fails (for example no such bucket or access
	 *             denied)
	 */
	public S3DeleteResult deleteObjectsRaw(String bucketName, List<ObjectIdentifier> keys) throws S3Exception {
		bucketName = improveBucketName(bucketName);

		// normalize and remove duplicates, the order is kept
		Map<String, ObjectIdentifier> unique = new LinkedHashMap<>();
		for (ObjectIdentifier kv: keys) {
			String key = improveObjectName(kv.key());
			if (Util.isEmpty(key, true)) throw new S3Exception("can't delete an object with an empty name");
			String versionId = Util.isEmpty(kv.versionId(), true) ? null : kv.versionId().trim();
			unique.putIfAbsent(deleteId(key, versionId), ObjectIdentifier.builder().key(key).versionId(versionId).build());
		}

		S3DeleteResult result = new S3DeleteResult();
		if (unique.isEmpty()) return result;

		List<ObjectIdentifier> all = new ArrayList<>(unique.values());

		// the directories of the objects that exist, an object that does not exist is no reason to create a directory
		Set<String> keyNames = new HashSet<>();
		for (ObjectIdentifier kv: all) {
			keyNames.add(kv.key());
		}
		Set<String> parents = new LinkedHashSet<>();
		for (ObjectIdentifier kv: all) {
			String parent = getParent(kv.key());
			if (parent == null || keyNames.contains(parent) || parents.contains(parent)) continue;
			flushExists(bucketName, parent);
			if (existsRaw(bucketName, parent)) parents.add(parent);
		}

		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			deleteBatches(client, bucketName, all, result);
			if (log != null) log.debug("S3", "deleted " + result.getDeleted().size() + " of " + all.size() + " objects in bucket [" + bucketName + "]");
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			// the cache is cleared for every key, also for the ones that failed, we do not know their state
			if (all.size() > DELETE_FLUSH_KEYS_MAX) flushExists(bucketName, false);
			else for (ObjectIdentifier kv: all) {
				flushExists(bucketName, kv.key());
			}
			client.release();
		}

		// a parent that existed before maybe was only a pseudo directory, so we make sure it still exists
		for (String parent: parents) {
			flushExists(bucketName, parent);
			if (!existsRaw(bucketName, parent)) createDirectoryRaw(bucketName, parent, null, null);
		}
		return result;
	}

	private static String deleteId(String key, String versionId) {
		return key + "\u0000" + (versionId == null ? "" : versionId);
	}

	/*
	 * removes all objects inside a bucket, unless maxAge is bigger than 0, in that case only objects
	 * are removed that exists for a longer time than max age.
	 * 
	 * @bucketName name of the bucket to clear
	 * 
	 * @maxAge max age of the objects to keep
	 */
	public void clearRaw(String bucketName, long maxAge) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			ListObjectsV2Request.Builder lor = ListObjectsV2Request.builder().bucket(bucketName);
			ListObjectsV2Response objects = listObjects(client, lor);
			{
				int sum = 0;
				while (true) {
					List<S3Object> summeries = objects.contents();
					sum += summeries.size();
					if (sum >= warnThreshold) logThreshold(sum, bucketName);
					List<ObjectIdentifier> filtered = toObjectKeyAndVersions(summeries, maxAge);
					if (filtered != null && filtered.size() > 0) {
						deleteObjects(client, bucketName, filtered, false);
					}

					if (Boolean.TRUE.equals(objects.isTruncated())) {
						objects = listObjects(client, lor.continuationToken(objects.nextContinuationToken()));
					}
					else {
						break;
					}
				}
				if (log != null) log.debug("S3", "Recursively delete all objects (" + sum + ") inside bucket  [" + bucketName + "]");
			}

			/* Get list of versions in a given bucket */

			ListObjectVersionsRequest.Builder lvr = ListObjectVersionsRequest.builder().bucket(bucketName).overrideConfiguration(ovr());
			ListObjectVersionsResponse versions = null;
			try {
				ListObjectVersionsRequest req = lvr.build();
				versions = client.call(c -> c.listObjectVersions(req));
			}
			catch (AwsServiceException ase) {
				// NoSuchBucket: nothing to delete. NotImplemented: the server (for example older MinIO) can not list versions,
				// so it has no versions to delete beyond the objects removed above.
				if (!"NoSuchBucket".equals(errorCode(ase)) && !"NotImplemented".equals(errorCode(ase)) && ase.statusCode() != 501) {
					throw ase;
				}
			}

			if (versions != null) {
				int sum = 0;
				while (true) {
					List<ObjectVersion> summeries = versions(versions);
					sum += summeries.size();
					for (ObjectVersion summary: summeries) {
						// with the version id, without it only a delete marker is added and the version stays
						deleteObject(client, bucketName, summary.key(), summary.versionId());
					}
					if (Boolean.TRUE.equals(versions.isTruncated())) {
						ListObjectVersionsRequest req = lvr.keyMarker(versions.nextKeyMarker()).versionIdMarker(versions.nextVersionIdMarker()).build();
						versions = client.call(c -> c.listObjectVersions(req));
					}
					else {
						break;
					}
				}
				if (log != null) log.debug("S3", "Recursively delete all the versions (" + sum + ") inside bucket  [" + bucketName + "]");

			}

			flushExists(bucketName, false);
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			client.release();
		}
	}

	private void createParentDirectory(String bucketName, String objectName, boolean noCache) throws S3Exception {
		String parent = getParent(objectName);
		if (parent == null) return;
		if (noCache) flushExists(bucketName, parent);
		if (!existsRaw(bucketName, parent)) createDirectoryRaw(bucketName, parent, null, null);
	}

	private String getParent(String objectName) throws S3Exception {
		objectName = improveObjectName(objectName, false);
		int index = objectName.lastIndexOf('/');
		if (index == -1) return null;
		return objectName.substring(0, index + 1);
	}

	/**
	 * 
	 * @param srcBucketName source bucket name to copy
	 * @param srcObjectName source object name to copy
	 * @param trgBucketName target bucket name to copy
	 * @param trgObjectName target object name to copy
	 * @param acl Access Control list (can be null)
	 * @param targetRegion region of the target bucket (only necessary if it differs from source and
	 *            does not exist yet)
	 * @throws S3Exception
	 */
	public void copyObjectRaw(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion) throws S3Exception {
		copyObjectRaw(srcBucketName, srcObjectName, trgBucketName, trgObjectName, acl, targetRegion, null);
	}

	/**
	 * Same as the copy above, with optional object properties. Without properties the copy keeps the metadata of the source object
	 * (S3 default). With metadata or headers defined, the metadata of the target is replaced: whatever is not defined
	 * is taken over from the source, user metadata is only taken over if not defined. A storage class only changes the storage class
	 * of the target.
	 * 
	 * @param opts object properties, can be null
	 */
	public void copyObjectRaw(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion, ObjectOptions opts)
			throws S3Exception {
		srcBucketName = improveBucketName(srcBucketName);
		srcObjectName = improveObjectName(srcObjectName, false);
		trgBucketName = improveBucketName(trgBucketName);
		trgObjectName = improveObjectName(trgObjectName, false);

		flushExists(srcBucketName, srcObjectName);
		flushExists(trgBucketName, trgObjectName);

		AmazonS3Client srcClient = getAmazonS3(srcBucketName, null);
		AmazonS3Client trgClient = getAmazonS3(null, targetRegion);

		// AmazonS3Client client = getAmazonS3(srcBucketName, null);

		try {
			CopyObjectRequest.Builder cob = CopyObjectRequest.builder().sourceBucket(srcBucketName).sourceKey(srcObjectName).destinationBucket(trgBucketName)
					.destinationKey(trgObjectName).overrideConfiguration(ovr());
			if (opts != null) {
				// the metadata of the version that is copied (LDEV-7144)
				if (opts.hasMetaData()) opts.replaceMetadata(cob, headObject(srcClient, srcBucketName, srcObjectName, opts.getSourceVersionId()));
				opts.applyTo(cob);
			}
			if (acl != null) setACL(cob, acl);
			CopyObjectRequest cor = cob.build();
			try {
				copy(trgClient, cor, acl, opts);
				if (log != null) log.debug("S3", "copy object from [" + srcBucketName + "/" + srcObjectName + " to " + trgBucketName + "/" + trgObjectName + "]");
			}
			catch (AwsServiceException se) {
				// could be an Pseudo folder
				if ("NoSuchKey".equals(errorCode(se))) {
					S3Info src = getRaw(srcBucketName, srcObjectName);
					if (src != null && src.isVirtual()) {
						throw new S3Exception("Cannot copy virtual folder", se);
					}
					throw toS3Exception(se);
				}
				else if ("NoSuchBucket".equals(errorCode(se)) && !doesBucketExist(srcClient, trgBucketName)) {
					boolean customACL = true;

					if (acl == null) {
						try {
							acl = getBucketAcl(srcClient, srcBucketName);
						}
						catch (AwsServiceException ase) {
							if ("AccessDenied".equals(errorCode(ase))) {
								// do nothing
							}
							else throw ase;
						}
						customACL = acl == null;
					}
					final Object bucketAcl = acl;

					// if no target region is defined, we create the bucket with the same region as the source
					if (Util.isEmpty(targetRegion, true)) {
						targetRegion = getBucketRegionRaw(srcBucketName, true).toString();
					}
					AmazonS3Client clientTarget = getAmazonS3(trgBucketName, targetRegion);
					AmazonS3Client clientSource = getAmazonS3(srcBucketName, null);
					try {
						try {
							createBucket(clientTarget, trgBucketName, bucketAcl);
							if (log != null) log.debug("S3", "create bucket [" + trgBucketName + "]");
						}
						catch (AwsServiceException e) {
							if (customACL) throw e;
							createBucket(clientTarget, trgBucketName, null);
						}

						copy(trgClient, cor, acl, opts);
						if (log != null)
							log.debug("S3", "copy object from [" + srcBucketName + "/" + srcObjectName + " to " + trgBucketName + "/" + trgObjectName + "] (fallback)");
					}
					finally {
						clientTarget.release();
						clientSource.release();
					}
				}
				else {
					throw copyFailed("could not copy [" + srcBucketName + "/" + srcObjectName + "] to [" + trgBucketName + "/" + trgObjectName + "]  ", se);
				}
			}
		}
		catch (AwsServiceException se) {
			throw copyFailed("could not copy [" + srcBucketName + "/" + srcObjectName + "] to [" + trgBucketName + "/" + trgObjectName + "]  ", se);
		}
		finally {
			srcClient.release();
			trgClient.release();
		}
	}

	// ------------------------------------------------------------------------------------------------
	// ------------------------------------------------------------------------------------------------
	// LDEV-7144: copy of objects larger than the limit of a single CopyObject request (5 GiB)
	// ------------------------------------------------------------------------------------------------

	/** the largest object a single CopyObject request can copy */
	static final long SINGLE_COPY_LIMIT = 5L * 1024L * 1024L * 1024L;
	private static final long MIN_PART_SIZE = 5L * 1024L * 1024L;
	private static final int MAX_PARTS = 10000;
	/**
	 * objects larger than this are copied with a multipart copy, below 5 GiB the size of the source is
	 * looked up before the copy (lucee.s3.multipartCopyThreshold, bytes). Read for every copy (a lookup
	 * in the system properties / environment), so it can be changed at runtime.
	 */
	static long multipartCopyThreshold() {
		return Math.min(SINGLE_COPY_LIMIT, toSize(S3Util.getSystemPropOrEnvVar("lucee.s3.multipartCopyThreshold", null), SINGLE_COPY_LIMIT, 1));
	}

	/** size of the parts of a multipart copy (lucee.s3.multipartCopyPartSize, bytes, at least 5 MiB) */
	static long multipartCopyPartSize() {
		return Math.max(MIN_PART_SIZE, toSize(S3Util.getSystemPropOrEnvVar("lucee.s3.multipartCopyPartSize", null), 256L * 1024L * 1024L, 1));
	}

	private static long toSize(String str, long defaultValue, long min) {
		if (Util.isEmpty(str, true)) return defaultValue;
		try {
			long l = Long.parseLong(str.trim());
			return l >= min ? l : defaultValue;
		}
		catch (NumberFormatException e) {
			return defaultValue;
		}
	}

	/**
	 * Copies an object: one CopyObject request (the fast path, no extra request), a multipart copy when
	 * S3 answers that the source is too large for a single copy. When the threshold is set below the
	 * limit of S3 (lucee.s3.multipartCopyThreshold), the size of the source is looked up first.
	 */
	private void copy(AmazonS3Client trgClient, CopyObjectRequest cor, Object acl, ObjectOptions opts) throws S3Exception {
		long threshold = multipartCopyThreshold();
		if (threshold < SINGLE_COPY_LIMIT) {
			HeadObjectResponse md = sourceMetadata(cor);
			if (contentLength(md) > threshold) {
				multipartCopy(trgClient, cor, acl, opts, md);
				return;
			}
		}
		try {
			trgClient.call(c -> c.copyObject(cor));
		}
		catch (AwsServiceException se) {
			if (!isCopySourceTooLarge(se)) throw se;
			multipartCopy(trgClient, cor, acl, opts, sourceMetadata(cor));
		}
	}

	private static boolean isCopySourceTooLarge(AwsServiceException se) {
		if (!"InvalidRequest".equals(errorCode(se))) return false;
		String msg = errorMessage(se);
		return msg != null && msg.toLowerCase().contains("larger than the maximum allowable size");
	}

	/** the metadata of the source of a copy (with the version of the copy), from the client of the source */
	private HeadObjectResponse sourceMetadata(CopyObjectRequest cor) throws S3Exception {
		AmazonS3Client client = getAmazonS3(cor.sourceBucket(), null);
		try {
			return headObject(client, cor.sourceBucket(), cor.sourceKey(), cor.sourceVersionId());
		}
		finally {
			client.release();
		}
	}

	/**
	 * Copies an object with a multipart upload: every part is copied with UploadPartCopy (sequentially,
	 * no threads) on the client of the target, all parts are bound to the ETag of the source, so a change
	 * of the source during the copy fails the copy instead of mixing two versions. On any failure the
	 * upload is aborted.
	 *
	 * @param srcMd metadata of the source (size, ETag, metadata)
	 */
	private void multipartCopy(AmazonS3Client trgClient, CopyObjectRequest cor, Object acl, ObjectOptions opts, HeadObjectResponse srcMd) throws S3Exception {
		String srcBucket = cor.sourceBucket();
		String srcKey = cor.sourceKey();
		String trgBucket = cor.destinationBucket();
		String trgKey = cor.destinationKey();
		long size = contentLength(srcMd);

		// UploadPartCopy does not take the metadata over, the target gets the metadata of the source,
		// or the new metadata merged into it (same as a single copy)
		CreateMultipartUploadRequest.Builder imur = CreateMultipartUploadRequest.builder().bucket(trgBucket).key(trgKey).overrideConfiguration(ovr());
		if (cor.metadataDirective() == MetadataDirective.REPLACE) metadataOf(cor, imur);
		else ObjectOptions.replaceMetadata(imur, srcMd, null);
		if (acl != null) setACL(imur, acl);
		if (opts != null && opts.getStorageClass() != null) imur.storageClass(opts.getStorageClass());

		long partSize = multipartCopyPartSize();
		if ((size + partSize - 1) / partSize > MAX_PARTS) {
			// grow the parts (in full MiB), so the object fits into the maximum number of parts
			long mib = 1024L * 1024L;
			partSize = ((size + MAX_PARTS - 1) / MAX_PARTS + mib - 1) / mib * mib;
		}
		String etag = removeQuotes(srcMd.eTag());
		int failPart = testFailPart();
		CreateMultipartUploadRequest cmur = imur.build();
		String uploadId = trgClient.call(c -> c.createMultipartUpload(cmur)).uploadId();
		boolean completed = false;
		try {
			List<CompletedPart> etags = new ArrayList<CompletedPart>();
			int partNumber = 1;
			for (long first = 0; first < size || (size == 0 && partNumber == 1); first += partSize, partNumber++) {
				if (partNumber == failPart) throw new S3Exception("multipart copy failed at part [" + partNumber + "] (test)");
				long last = Math.min(first + partSize, size) - 1;
				UploadPartCopyRequest.Builder cpb = UploadPartCopyRequest.builder().sourceBucket(srcBucket).sourceKey(srcKey).sourceVersionId(cor.sourceVersionId())
						.destinationBucket(trgBucket).destinationKey(trgKey).uploadId(uploadId).partNumber(partNumber).overrideConfiguration(ovr());
				if (size > 0) cpb.copySourceRange("bytes=" + first + "-" + last);
				if (etag != null) cpb.copySourceIfMatch(etag);
				UploadPartCopyRequest cpr = cpb.build();
				UploadPartCopyResponse res = trgClient.call(c -> c.uploadPartCopy(cpr));
				etags.add(CompletedPart.builder().partNumber(partNumber).eTag(res.copyPartResult() == null ? null : removeQuotes(res.copyPartResult().eTag())).build());
				if (size == 0) break;
			}
			completeMultipartUpload(trgClient, trgBucket, trgKey, uploadId, etags);
			completed = true;
			if (log != null) log.debug("S3", "multipart copy (" + etags.size() + " parts) from [" + srcBucket + "/" + srcKey + "] to [" + trgBucket + "/" + trgKey + "]");
		}
		finally {
			if (!completed) {
				try {
					abortMultipartUpload(trgClient, trgBucket, trgKey, uploadId);
				}
				catch (Exception e) {
					if (log != null) log.error("S3", "could not abort the multipart copy [" + uploadId + "] of [" + trgBucket + "/" + trgKey + "]", e);
				}
			}
		}
	}

	/**
	 * test hook: the system property lucee.s3.test.multipartCopyFailPart makes the multipart copy fail at
	 * that part (to test that the upload is aborted), 0 = off
	 */
	private static int testFailPart() {
		String str = System.getProperty("lucee.s3.test.multipartCopyFailPart");
		if (Util.isEmpty(str, true)) return 0;
		try {
			return Integer.parseInt(str.trim());
		}
		catch (NumberFormatException e) {
			return 0;
		}
	}

	// ------------------------------------------------------------------------------------------------
	// LDEV-7143: multipart upload driven from the outside (create, complete, abort, list)
	// ------------------------------------------------------------------------------------------------

	/**
	 * starts a multipart upload, a missing bucket is not created
	 *
	 * @param acl a String or an AccessControlPolicy, can be null
	 * @param region region of the call (bucket mapping), can be null
	 * @param opts metadata, headers, storage class, can be null
	 * @return the upload id
	 */
	public String createMultipartUpload(String bucketName, String objectName, Object acl, String region, ObjectOptions opts) throws S3Exception {
		bucketName = toRemoteBucket(bucketName, region);
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName, false);
		CreateMultipartUploadRequest.Builder imur = CreateMultipartUploadRequest.builder().bucket(bucketName).key(objectName).overrideConfiguration(ovr());
		if (opts != null) opts.applyTo(imur);
		if (acl != null) setACL(imur, acl);
		CreateMultipartUploadRequest req = imur.build();
		AmazonS3Client client = getAmazonS3(bucketName, region);
		try {
			String uploadId = client.call(c -> c.createMultipartUpload(req)).uploadId();
			// the upload id is a bearer for the upload, only at debug level
			if (log != null) log.debug("S3", "create multipart upload for [" + bucketName + "/" + objectName + "]");
			return uploadId;
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			client.release();
		}
	}

	/**
	 * completes a multipart upload
	 *
	 * @param parts the parts, sorted by the part number
	 */
	public CompleteMultipartUploadResponse completeMultipartUpload(String bucketName, String objectName, String uploadId, List<CompletedPart> parts) throws S3Exception {
		bucketName = improveBucketName(rb(bucketName));
		objectName = improveObjectName(objectName, false);
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			CompleteMultipartUploadResponse res = completeMultipartUpload(client, bucketName, objectName, uploadId, parts);
			if (log != null) log.debug("S3", "complete multipart upload (" + parts.size() + " parts) for [" + bucketName + "/" + objectName + "]");
			return res;
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			client.release();
			flushExists(bucketName, objectName);
		}
	}

	/**
	 * aborts a multipart upload
	 *
	 * @param ignoreMissing an upload that does not exist (NoSuchUpload) is not an error
	 */
	public void abortMultipartUpload(String bucketName, String objectName, String uploadId, boolean ignoreMissing) throws S3Exception {
		bucketName = improveBucketName(rb(bucketName));
		objectName = improveObjectName(objectName, false);
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			abortMultipartUpload(client, bucketName, objectName, uploadId);
		}
		catch (AwsServiceException se) {
			if (ignoreMissing && "NoSuchUpload".equals(errorCode(se))) return;
			throw toS3Exception(se);
		}
		finally {
			client.release();
		}
	}

	/**
	 * the multipart uploads of a bucket that are not completed or aborted, not cached
	 *
	 * @param prefix only uploads of objects with this prefix, can be null
	 * @param maxResults maximum number of rows, 0 for all
	 * @return query with the columns objectName, uploadId, initiated, storageClass, owner, initiator
	 */
	public Query listMultipartUploads(String bucketName, String prefix, long maxResults) throws S3Exception, PageException {
		bucketName = improveBucketName(rb(bucketName));
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Creation creator = eng.getCreationUtil();
		Key kName = creator.createKey("objectName"), kId = creator.createKey("uploadId"), kInit = creator.createKey("initiated"),
				kClass = creator.createKey("storageClass"), kOwner = creator.createKey("owner"), kInitiator = creator.createKey("initiator");
		Query qry = creator.createQuery(new Key[] { kName, kId, kInit, kClass, kOwner, kInitiator }, 0, "uploads");
		int pageSize = pageSize("lucee.s3.listUploadsPageSize");
		if (maxResults > 0 && maxResults < pageSize) pageSize = (int) maxResults; // no need to fetch more rows than returned
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			ListMultipartUploadsRequest.Builder req = ListMultipartUploadsRequest.builder().bucket(bucketName).maxUploads(pageSize).overrideConfiguration(ovr());
			if (!Util.isEmpty(prefix)) req.prefix(improveObjectName(prefix));
			while (true) {
				ListMultipartUploadsRequest r = req.build();
				ListMultipartUploadsResponse listing = client.call(c -> c.listMultipartUploads(r));
				for (MultipartUpload mu: listing.uploads()) {
					if (maxResults > 0 && qry.getRecordcount() >= maxResults) return qry;
					int row = qry.addRow();
					qry.setAt(kName, row, mu.key());
					qry.setAt(kId, row, mu.uploadId());
					qry.setAt(kInit, row, mu.initiated() == null ? null : creator.createDateTime(mu.initiated().toEpochMilli()));
					qry.setAt(kClass, row, mu.storageClassAsString());
					qry.setAt(kOwner, row, mu.owner() == null ? null : mu.owner().displayName());
					qry.setAt(kInitiator, row, mu.initiator() == null ? null : mu.initiator().displayName());
				}
				if (!Boolean.TRUE.equals(listing.isTruncated()) || (maxResults > 0 && qry.getRecordcount() >= maxResults)) return qry;
				req.keyMarker(listing.nextKeyMarker());
				req.uploadIdMarker(listing.nextUploadIdMarker());
			}
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			client.release();
		}
	}

	/**
	 * the parts uploaded so far for a multipart upload, not cached
	 *
	 * @param maxResults maximum number of rows, 0 for all
	 * @return query with the columns partNumber, size, eTag, lastModified
	 */
	public Query listParts(String bucketName, String objectName, String uploadId, long maxResults) throws S3Exception, PageException {
		bucketName = improveBucketName(rb(bucketName));
		objectName = improveObjectName(objectName, false);
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Creation creator = eng.getCreationUtil();
		Key kNr = creator.createKey("partNumber"), kSize = creator.createKey("size"), kETag = creator.createKey("eTag"), kMod = creator.createKey("lastModified");
		Query qry = creator.createQuery(new Key[] { kNr, kSize, kETag, kMod }, 0, "parts");
		int pageSize = pageSize("lucee.s3.listPartsPageSize");
		if (maxResults > 0 && maxResults < pageSize) pageSize = (int) maxResults; // no need to fetch more rows than returned
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			ListPartsRequest.Builder req = ListPartsRequest.builder().bucket(bucketName).key(objectName).uploadId(uploadId).maxParts(pageSize).overrideConfiguration(ovr());
			while (true) {
				ListPartsRequest r = req.build();
				ListPartsResponse listing = client.call(c -> c.listParts(r));
				for (Part ps: listing.parts()) {
					if (maxResults > 0 && qry.getRecordcount() >= maxResults) return qry;
					int row = qry.addRow();
					qry.setAt(kNr, row, Double.valueOf(ps.partNumber() == null ? 0 : ps.partNumber().intValue()));
					qry.setAt(kSize, row, Double.valueOf(ps.size() == null ? 0 : ps.size().longValue()));
					qry.setAt(kETag, row, removeQuotes(ps.eTag()));
					qry.setAt(kMod, row, ps.lastModified() == null ? null : creator.createDateTime(ps.lastModified().toEpochMilli()));
				}
				if (!Boolean.TRUE.equals(listing.isTruncated()) || (maxResults > 0 && qry.getRecordcount() >= maxResults)) return qry;
				req.partNumberMarker(listing.nextPartNumberMarker());
			}
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			client.release();
		}
	}

	/** page size of a listing (system property / environment variable), 1 - 1000, default 1000 */
	private static int pageSize(String name) {
		String str = S3Util.getSystemPropOrEnvVar(name, null);
		if (Util.isEmpty(str, true)) return 1000;
		try {
			int i = Integer.parseInt(str.trim());
			return i < 1 ? 1000 : Math.min(i, 1000);
		}
		catch (NumberFormatException e) {
			return 1000;
		}
	}

	private void releaseEL(AmazonS3Client client) {
		try {
			if (client != null) client.release();
		}
		catch (Exception e) {

		}
	}

	/**
	 * 
	 * @param srcBucketName source bucket name to copy
	 * @param srcObjectName source object name to copy
	 * @param trgBucketName target bucket name to copy
	 * @param trgObjectName target object name to copy
	 * @param acl Access Control list, a String or an AccessControlPolicy (can be null)
	 * @param targetRegion region of the target bucket (only necessary if it differs from source and
	 *            does not exist yet)
	 * @throws S3Exception
	 */
	public void moveObjectRaw(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion)
			throws S3Exception {
		moveObjectRaw(srcBucketName, srcObjectName, trgBucketName, trgObjectName, acl, targetRegion, null);
	}

	/**
	 * Same as the move above, with optional object properties, see copyObject.
	 */
	public void moveObjectRaw(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion, ObjectOptions opts)
			throws S3Exception {
		copyObjectRaw(srcBucketName, srcObjectName, trgBucketName, trgObjectName, acl, targetRegion, opts);
		deleteRaw(srcBucketName, srcObjectName, true);
	}

	/**
	 * Copies a directory with everything below it to a new location with a minimum of requests: one
	 * listing of the source (instead of looking up every single object on its own) and one copy request
	 * for every object.
	 * 
	 * @param srcBucketName source bucket name
	 * @param srcObjectName source directory
	 * @param trgBucketName target bucket name
	 * @param trgObjectName target directory
	 * @param acl Access Control list (can be null)
	 * @param targetRegion region of the target bucket (only necessary if it does not exist yet)
	 * @return the keys of the source objects that have been copied
	 * @throws S3Exception
	 */
	public List<String> copyDirectoryRaw(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion)
			throws S3Exception {
		srcBucketName = improveBucketName(srcBucketName);
		trgBucketName = improveBucketName(trgBucketName);
		final String srcDir = improveObjectName(srcObjectName, true);
		final String trgDir = improveObjectName(trgObjectName, true);

		List<String> keys = listKeys(srcBucketName, srcDir);
		if (keys.isEmpty()) throw new S3Exception("can't copy directory [" + srcBucketName + "/" + srcDir + "], directory does not exist");

		// the parent of the target (and the bucket) must exist, the same as when the target gets created
		// as a directory
		if (!srcBucketName.equals(trgBucketName) && !existsRaw(trgBucketName)) createDirectoryRaw(trgBucketName, acl, targetRegion);
		createParentDirectory(trgBucketName, trgDir, false);

		flushExists(srcBucketName, srcDir);
		flushExists(trgBucketName, trgDir);

		AmazonS3Client trgClient = getAmazonS3(null, targetRegion);
		String src = null;
		String trg = null;
		try {
			for (String key: keys) {
				src = key;
				trg = trgDir + key.substring(srcDir.length());
				CopyObjectRequest.Builder cob = CopyObjectRequest.builder().sourceBucket(srcBucketName).sourceKey(src).destinationBucket(trgBucketName).destinationKey(trg)
						.overrideConfiguration(ovr());
				if (acl != null) setACL(cob, acl);
				copy(trgClient, cob.build(), acl, null);
			}
			if (log != null) log.debug("S3", "copy directory (" + keys.size() + " objects) from [" + srcBucketName + "/" + srcDir + "] to [" + trgBucketName + "/" + trgDir + "]");
		}
		catch (AwsServiceException se) {
			throw copyFailed("could not copy [" + srcBucketName + "/" + src + "] to [" + trgBucketName + "/" + trg + "]  ", se);
		}
		finally {
			trgClient.release();
			flushExists(srcBucketName, srcDir);
			flushExists(trgBucketName, trgDir);
		}
		return keys;
	}

	/**
	 * Moves a directory with everything below it to a new location with a minimum of requests: one
	 * listing of the source, one copy request for every object and one delete request for every 1000
	 * objects. The source is only removed when everything has been copied.
	 * 
	 * @param srcBucketName source bucket name
	 * @param srcObjectName source directory
	 * @param trgBucketName target bucket name
	 * @param trgObjectName target directory
	 * @param acl Access Control list (can be null)
	 * @param targetRegion region of the target bucket (only necessary if it does not exist yet)
	 * @throws S3Exception
	 */
	public void moveDirectoryRaw(String srcBucketName, String srcObjectName, String trgBucketName, String trgObjectName, Object acl, String targetRegion) throws S3Exception {
		List<String> keys = copyDirectoryRaw(srcBucketName, srcObjectName, trgBucketName, trgObjectName, acl, targetRegion);

		srcBucketName = improveBucketName(srcBucketName);
		final String srcDir = improveObjectName(srcObjectName, true);

		AmazonS3Client client = getAmazonS3(srcBucketName, null);
		try {
			for (int from = 0; from < keys.size(); from += DELETE_BATCH_SIZE) {
				List<ObjectIdentifier> batch = new ArrayList<>();
				for (String key: keys.subList(from, Math.min(from + DELETE_BATCH_SIZE, keys.size()))) {
					batch.add(ObjectIdentifier.builder().key(key).build());
				}
				deleteObjects(client, srcBucketName, batch, true);
			}
			if (log != null) log.debug("S3", "deleted directory (" + keys.size() + " objects) [" + srcBucketName + "/" + srcDir + "]");
			flushExists(srcBucketName, srcDir);
			// the parent was maybe only a pseudo directory, so we make sure it still exists
			createParentDirectory(srcBucketName, srcDir, true);
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			flushExists(srcBucketName, srcDir);
			client.release();
		}
	}

	/**
	 * list the keys of all objects below the given directory (name needs to end with a slash)
	 */
	private List<String> listKeys(String bucketName, String dirName) throws S3Exception {
		List<String> keys = new ArrayList<>();
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			ListObjectsV2Request.Builder lor = ListObjectsV2Request.builder().bucket(bucketName).prefix(dirName);
			ListObjectsV2Response objects = listObjects(client, lor);
			while (true) {
				for (S3Object summary: objects.contents()) {
					if (summary.key().startsWith(dirName)) keys.add(summary.key());
				}
				if (keys.size() >= warnThreshold) logThreshold(keys.size(), bucketName + "/" + dirName);
				if (!Boolean.TRUE.equals(objects.isTruncated())) break;
				objects = listObjects(client, lor.continuationToken(objects.nextContinuationToken()));
			}
			if (log != null) log.debug("S3", "list objects (" + keys.size() + ") for [" + bucketName + "/" + dirName + "]");
		}
		catch (AwsServiceException se) {
			throw toS3Exception(se);
		}
		finally {
			client.release();
		}
		return keys;
	}

	private void flushExists(String bucketName, boolean flushRegionCache) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		String prefix = bucketName + ":";
		cache.buckets = null;
		_flush(cache.exists, prefix, null);
		_flush(cache.objects, prefix, null);
		if (cache.existBuckets != null) cache.existBuckets.remove(bucketName);
		if (flushRegionCache) {
			cache.bucketRegions.remove(bucketName);
		}
	}

	private void flushExists(String bucketName, String objectName) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		String nameDir = improveObjectName(objectName, true);
		String nameFile = improveObjectName(objectName, false);
		String exact = bucketName + ":" + nameFile;
		String prefix = bucketName + ":" + nameDir;
		String prefix2 = bucketName + ":";
		_flush(cache.exists, prefix, exact);
		_flush(cache.objects, prefix2, exact);
	}

	private void _flush(Map<String, ?> map, String prefix, String exact) {
		if (map == null) return;

		Iterator<?> it = map.entrySet().iterator();
		Entry<String, ?> e;
		String key;
		long now = System.currentTimeMillis();
		Boolean isS3Info = null;
		while (it.hasNext()) {
			e = (Entry<String, ?>) it.next();
			key = e.getKey();
			if (key == null) continue;
			if (isS3Info == null) isS3Info = e.getValue() instanceof S3Info;

			if ((exact != null && key.equals(exact)) || (prefix != null && key.startsWith(prefix))) {
				map.remove(key);
			}
			else if (prefix != null && prefix.startsWith(key + "/") && e.getValue() instanceof NotExisting) {
				map.remove(key);
			}
			else if (isS3Info.booleanValue() && ((S3Info) e.getValue()).cachedAt() + cache.getMaxLifetime() < now) {
				map.remove(key);
			}
		}
	}

	/**
	 * 
	 * @param bucketName target bucket to create if not already exists
	 * @param objectName object to create
	 * @param data object content
	 * @param acl access control list
	 * @param region if bucket is not already existing, it get created using that region, if it is not
	 *            defined the default region defined with the constructor is used
	 * @throws S3Exception
	 */

	public void writeRaw(String bucketName, String objectName, String data, String mimeType, Charset charset, Object acl, String region) throws IOException {
		writeRaw(bucketName, objectName, data, mimeType, charset, acl, region, null);
	}

	/**
	 * Same as the write above, with optional object properties (metadata, headers, storage class).
	 * 
	 * @param opts object properties, can be null
	 */
	public void writeRaw(String bucketName, String objectName, String data, String mimeType, Charset charset, Object acl, String region, ObjectOptions opts) throws IOException {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName, false);
		flushExists(bucketName, objectName);
		if (log != null) log.debug("S3", "write string (" + (data == null ? 0 : data.length()) + ") to [" + bucketName + "/" + objectName + "]");
		AmazonS3Client client = getAmazonS3(bucketName, region);
		String ct = toContentType(mimeType, charset, null);
		byte[] bytes = charset == null ? data.getBytes() : data.getBytes(charset);

		// unlikely this ever happen, so we do not write extra code for this
		// LDEV-7161: large strings are uploaded in parallel parts with the S3 Transfer Manager
		if (bytes.length > S3Transfers.threshold() && S3Transfers.enabled()) {
			try {
				S3Transfers.Holder h = client.transfers();
				if (h != null) {
					transferUploadBytes(client, h, bucketName, objectName, bytes, ct, opts, acl, region, ct);
					return;
				}
			}
			finally {
				client.release();
			}
		}

		if (data.length() > maxSize) {

			File tmp = File.createTempFile("writeString-", ".txt");
			try {
				Util.copy(new ByteArrayInputStream(bytes), new FileOutputStream(tmp), true, true);
				writeRaw(bucketName, objectName, tmp, acl, region, ObjectOptions.withDefaultContentType(opts, ct));
				return;
			}
			finally {
				tmp.delete();
			}
		}
		else {
			PutObjectRequest por = putRequest(bucketName, objectName, ct, opts, acl);
			RequestBody body = bytesBody(bytes, por.contentType());
			try {
				try {
					client.call(c -> c.putObject(por, body));
					flushExists(bucketName, objectName);
				}
				catch (AwsServiceException ase) {
					if ("EntityTooLarge".equals(errorCode(ase))) {
						S3Exception s3e = toS3Exception(ase);
						if (s3e.getProposedSize() != 0 && s3e.getProposedSize() < maxSize) {
							maxSize = s3e.getProposedSize();
							writeRaw(bucketName, objectName, data, mimeType, charset, acl, region, opts);
							return;
						}
						throw s3e;
					}
					if ("NoSuchBucket".equals(errorCode(ase))) {
						createDirectoryRaw(bucketName, acl, region);
						writeRaw(bucketName, objectName, data, mimeType, charset, acl, region, opts);
						return;
					}
					else throw toS3Exception(ase, bucketName, objectName);
				}
			}
			catch (AwsServiceException se) {
				throw toS3Exception(se, bucketName, objectName);
			}
			finally {
				client.release();
			}
		}
	}

	public void writeRaw(String bucketName, String objectName, byte[] data, String mimeType, Object acl, String region) throws IOException {
		writeRaw(bucketName, objectName, data, mimeType, acl, region, null);
	}

	/**
	 * Same as the write above, with optional object properties (metadata, headers, storage class).
	 * 
	 * @param opts object properties, can be null
	 */
	public void writeRaw(String bucketName, String objectName, byte[] data, String mimeType, Object acl, String region, ObjectOptions opts) throws IOException {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName, false);
		if (log != null) log.debug("S3", "write byte array (" + (data == null ? 0 : data.length) + ") to [" + bucketName + "/" + objectName + "]");

		flushExists(bucketName, objectName);
		AmazonS3Client client = getAmazonS3(bucketName, region);

		// LDEV-7161: large byte arrays are uploaded in parallel parts with the S3 Transfer Manager
		if (data != null && S3Transfers.useFor(data.length)) {
			try {
				S3Transfers.Holder h = client.transfers();
				if (h != null) {
					String ct = CFMLEngineFactory.getInstance().getResourceUtil().getMimeType(data, null);
					transferUploadBytes(client, h, bucketName, objectName, data, ct, opts, acl, region, mimeType);
					return;
				}
			}
			finally {
				client.release();
			}
		}

		// create a PutObjectRequest passing the folder name suffixed by /
		if (data.length > maxSize) {
			File tmp = File.createTempFile("writeBytes-", ".txt");
			try {
				Util.copy(new ByteArrayInputStream(data), new FileOutputStream(tmp), true, true);
				writeRaw(bucketName, objectName, tmp, acl, region, ObjectOptions.withDefaultContentType(opts, mimeType));
				return;
			}
			finally {
				tmp.delete();
			}
		}
		else {
			String ct = CFMLEngineFactory.getInstance().getResourceUtil().getMimeType(data, null);
			PutObjectRequest por = putRequest(bucketName, objectName, ct, opts, acl);
			RequestBody body = bytesBody(data, por.contentType());
			try {
				try {
					client.call(c -> c.putObject(por, body));
					flushExists(bucketName, objectName);
				}
				catch (AwsServiceException ase) {
					if ("NoSuchBucket".equals(errorCode(ase))) {
						createDirectoryRaw(bucketName, acl, region);
						client.call(c -> c.putObject(por, body));
						flushExists(bucketName, objectName);
					}
					else throw toS3Exception(ase, bucketName, objectName);
				}

			}
			catch (AwsServiceException se) {
				throw toS3Exception(se, bucketName, objectName);
			}
			finally {
				client.release();
			}
		}
	}

	public void writeRaw(String bucketName, String objectName, File file, Object acl, String region) throws IOException {
		writeRaw(bucketName, objectName, file, acl, region, null);
	}

	/**
	 * Same as the write above, with optional object properties (metadata, headers, storage class).
	 * 
	 * @param opts object properties, can be null
	 */
	public void writeRaw(String bucketName, String objectName, File file, Object acl, String region, ObjectOptions opts) throws IOException {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName, false);
		if (log != null) log.debug("S3", "write file [" + file + "] to [" + bucketName + "/" + objectName + "]");
		String ct = CFMLEngineFactory.getInstance().getResourceUtil().getMimeType(max1000(file), null);
		flushExists(bucketName, objectName);

		AmazonS3Client client = getAmazonS3(bucketName, region);
		// send request to S3 to create folder

		// LDEV-7161: large files are uploaded in parallel parts with the S3 Transfer Manager
		if (S3Transfers.useFor(file.length())) {
			try {
				S3Transfers.Holder h = client.transfers();
				if (h != null) {
					transferUploadFile(client, h, bucketName, objectName, file, ct, opts, acl, region);
					return;
				}
			}
			finally {
				client.release();
			}
		}

		if (file.length() >= maxSize) {
			String uploadId = null;
			boolean completed = false;
			try {
				// Create a list of ETag objects. You retrieve ETags for each object part uploaded,
				// then, after each individual part has been uploaded, pass the list of ETags to
				// the request to complete the upload.
				List<CompletedPart> partETags = new ArrayList<CompletedPart>();

				long contentLength = file.length();
				long partSize = 100 * 1024 * 1024; // Set part size to 100 MB.

				// Initiate the multipart upload.
				CreateMultipartUploadRequest.Builder initBuilder = CreateMultipartUploadRequest.builder().bucket(bucketName).key(objectName).overrideConfiguration(ovr());
				if (ct != null) initBuilder.contentType(ct);
				if (opts != null) opts.applyTo(initBuilder);
				Checksums.apply(initBuilder); // LDEV-7165
				CreateMultipartUploadRequest initRequest = initBuilder.build();
				uploadId = client.call(c -> c.createMultipartUpload(initRequest)).uploadId();

				// Upload the file parts.
				long filePosition = 0;
				long total = 0;
				for (int i = 1; filePosition < contentLength; i++) {
					// Because the last part could be less than 100 MB, adjust the part size as needed.
					partSize = Math.min(partSize, (contentLength - filePosition));
					total += partSize;
					// Create the request to upload a part.
					UploadPartRequest uploadRequest = UploadPartRequest.builder().bucket(bucketName).key(objectName).uploadId(uploadId).partNumber(i).contentLength(partSize)
							.overrideConfiguration(ovr()).build();
					RequestBody partBody = AmazonS3Client.fileSectionBody(file, filePosition, partSize);
					// TODO set ACL
					// Upload the part and add the response's ETag to our list.
					UploadPartResponse uploadResult = client.call(c -> c.uploadPart(uploadRequest, partBody));
					partETags.add(CompletedPart.builder().partNumber(i).eTag(removeQuotes(uploadResult.eTag())).build());

					filePosition += partSize;
				}

				// Complete the multipart upload.
				completeMultipartUpload(client, bucketName, objectName, uploadId, partETags);
				completed = true;
				if (acl != null) {
					setAccessControlListRaw(client, bucketName, objectName, acl);
				}

			}
			catch (AwsServiceException ase) {
				if ("NoSuchBucket".equals(errorCode(ase))) {
					createDirectoryRaw(bucketName, acl, region);
					writeRaw(bucketName, objectName, file, acl, region, opts);
					return;
				}
				else throw toS3Exception(ase, bucketName, objectName);
			}
			finally {
				// a failed upload is aborted, so its parts are not kept (and billed)
				if (uploadId != null && !completed) {
					try {
						abortMultipartUpload(client, bucketName, objectName, uploadId);
					}
					catch (Exception e) {
						if (log != null) log.error("S3", "could not abort the multipart upload [" + uploadId + "] of [" + bucketName + "/" + objectName + "]", e);
					}
				}
				client.release();
			}

		}
		else {

			// create a PutObjectRequest passing the folder name suffixed by /
			try {
				PutObjectRequest por = putRequest(bucketName, objectName, ct, opts, acl);
				RequestBody body = AmazonS3Client.fileSectionBody(file, 0, file.length());
				client.call(c -> c.putObject(por, body));
				flushExists(bucketName, objectName);
			}

			catch (AwsServiceException ase) {
				// Error Code: EntityTooLarge

				// Your proposed upload exceeds the maximum allowed
				// size;error-code:EntityTooLarge;ProposedSize:5800000000;MaxSizeAllowed:5368709120
				if ("EntityTooLarge".equals(errorCode(ase))) {
					S3Exception s3e = toS3Exception(ase);
					if (s3e.getProposedSize() != 0 && s3e.getProposedSize() < maxSize) {
						maxSize = s3e.getProposedSize();
						writeRaw(bucketName, objectName, file, acl, region, opts);
						return;
					}
					throw s3e;
				}
				if ("NoSuchBucket".equals(errorCode(ase))) {
					createDirectoryRaw(bucketName, acl, region);
					writeRaw(bucketName, objectName, file, acl, region, opts);
					return;
				}
				else throw toS3Exception(ase, bucketName, objectName);
			}
			finally {
				client.release();
			}
		}
	}

	public void writeRaw(String bucketName, String objectName, Resource res, Object acl, String region) throws IOException {
		writeRaw(bucketName, objectName, res, acl, region, null);
	}

	/**
	 * Same as the write above, with optional object properties (metadata, headers, storage class).
	 * 
	 * @param opts object properties, can be null
	 */
	public void writeRaw(String bucketName, String objectName, Resource res, Object acl, String region, ObjectOptions opts) throws IOException {

		if (res instanceof File) {
			writeRaw(bucketName, objectName, (File) res, acl, region, opts);
			return;
		}
		if (log != null) log.debug("S3", "write resource [" + res + "] to [" + bucketName + "/" + objectName + "]");
		String ct = CFMLEngineFactory.getInstance().getResourceUtil().getMimeType(max1000(res), null);
		// writeRaw(bucketName, objectName, res.getInputStream(), res.length(), true, ct, acl, region);

		try {
			bucketName = improveBucketName(bucketName);
			objectName = improveObjectName(objectName, false);
			flushExists(bucketName, objectName);

			// send request to S3 to create folder
			AmazonS3Client client = getAmazonS3(bucketName, region);

			// LDEV-7161: large resources are uploaded in parallel parts with the S3 Transfer Manager
			if (S3Transfers.useFor(res.length())) {
				S3Transfers.Holder h = client.transfers();
				if (h != null) {
					File tmp = File.createTempFile("writeResource-", ".tmp");
					try {
						Util.copy(res.getInputStream(), new FileOutputStream(tmp), true, true);
						transferUploadFile(client, h, bucketName, objectName, tmp, ct, ObjectOptions.withDefaultContentType(opts, ct), acl, region);
						return;
					}
					finally {
						tmp.delete();
						client.release();
					}
				}
			}

			if (res.length() > maxSize) {
				File tmp = File.createTempFile("writeResource-", ".txt");
				try {
					Util.copy(res.getInputStream(), new FileOutputStream(tmp), true, true);
					writeRaw(bucketName, objectName, tmp, acl, region, ObjectOptions.withDefaultContentType(opts, ct));
					return;
				}
				finally {
					tmp.delete();
				}
			}
			else {
				InputStream is = null;
				// create a PutObjectRequest passing the folder name suffixed by /

				try {

					PutObjectRequest por = putRequest(bucketName, objectName, ct, opts, acl);
					RequestBody body = AmazonS3Client.streamBody(is = getInputStream(res), READ_LIMIT, res.length(),
							por.contentType() == null ? "application/octet-stream" : por.contentType());
					client.call(c -> c.putObject(por, body));
					flushExists(bucketName, objectName);
				}
				catch (AwsServiceException ase) {
					if ("EntityTooLarge".equals(errorCode(ase))) {
						S3Exception s3e = toS3Exception(ase);
						if (s3e.getProposedSize() != 0 && s3e.getProposedSize() < maxSize) {
							maxSize = s3e.getProposedSize();
							writeRaw(bucketName, objectName, res, acl, region, opts);
							return;
						}
						throw s3e;
					}
					if ("NoSuchBucket".equals(errorCode(ase))) {
						createDirectoryRaw(bucketName, acl, region);
						writeRaw(bucketName, objectName, res, acl, region, opts);
						return;
					}
					else throw toS3Exception(ase, bucketName, objectName);
				}
				finally {
					Util.closeEL(is);
					client.release();
				}
			}

		}
		catch (AwsServiceException se) {
			throw toS3Exception(se, bucketName, objectName);
		}
	}

	// ------------------------------------------------------------------------------------------------
	// LDEV-7161: uploads with the SDK v2 S3 Transfer Manager
	// ------------------------------------------------------------------------------------------------

	/**
	 * uploads a file with the transfer manager. A missing bucket is created and the upload repeated, like the
	 * synchronous path. The client is released by the caller.
	 */
	private void transferUploadFile(AmazonS3Client client, S3Transfers.Holder h, String bucketName, String objectName, File file, String ct, ObjectOptions opts,
			Object acl, String region) throws IOException {
		PutObjectRequest por = putRequest(bucketName, objectName, ct, opts, acl);
		try {
			try {
				S3Transfers.uploadFile(h, por, file);
			}
			catch (AwsServiceException ase) {
				if (!"NoSuchBucket".equals(errorCode(ase))) throw ase;
				createDirectoryRaw(bucketName, acl, region);
				S3Transfers.uploadFile(h, por, file);
			}
			flushExists(bucketName, objectName);
			if (log != null) log.debug("S3", "uploaded [" + file + "] to [" + bucketName + "/" + objectName + "] with the transfer manager"
					+ (h.crt ? " (CRT)" : ""));
		}
		catch (AwsServiceException ase) {
			throw toS3Exception(ase, bucketName, objectName);
		}
		catch (SdkException e) {
			throw toS3Exception(e);
		}
	}

	private void transferUploadBytes(AmazonS3Client client, S3Transfers.Holder h, String bucketName, String objectName, byte[] data, String ct, ObjectOptions opts,
			Object acl, String region, String mimeType) throws IOException {
		PutObjectRequest por = putRequest(bucketName, objectName, ct, ObjectOptions.withDefaultContentType(opts, mimeType), acl);
		try {
			try {
				S3Transfers.uploadBytes(h, por, data);
			}
			catch (AwsServiceException ase) {
				if (!"NoSuchBucket".equals(errorCode(ase))) throw ase;
				createDirectoryRaw(bucketName, acl, region);
				S3Transfers.uploadBytes(h, por, data);
			}
			flushExists(bucketName, objectName);
		}
		catch (AwsServiceException ase) {
			throw toS3Exception(ase, bucketName, objectName);
		}
		catch (SdkException e) {
			throw toS3Exception(e);
		}
	}

	/**
	 * LDEV-7161: downloads the object into a local file with the transfer manager (parallel ranged requests) when the
	 * transfer manager is enabled and the object is larger than the threshold. Returns false when the caller should use
	 * the normal streaming copy.
	 */
	public boolean downloadToFile(String bucketName, String objectName, File target) throws IOException {
		if (!S3Transfers.enabled() || target == null) return false;
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName, false);
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			S3Transfers.Holder h = client.transfers();
			if (h == null) return false;
			HeadObjectResponse md;
			try {
				md = headObject(client, bucketName, objectName, null);
			}
			catch (AwsServiceException ase) {
				return false;
			}
			if (md.contentLength() == null || !S3Transfers.useFor(md.contentLength().longValue())) return false;
			File parent = target.getAbsoluteFile().getParentFile();
			if (parent != null && !parent.exists()) parent.mkdirs();
			GetObjectRequest gor = GetObjectRequest.builder().bucket(bucketName).key(objectName).overrideConfiguration(ovr()).build();
			try {
				S3Transfers.downloadFile(h, gor, target);
			}
			catch (AwsServiceException ase) {
				throw toS3Exception(ase);
			}
			catch (SdkException e) {
				// some S3 compatible servers (older MinIO versions) ignore the partNumber of a GetObject request and send
				// the whole object, the multipart download then fails; fall back to the normal streaming download
				if (Thread.currentThread().isInterrupted()) throw toS3Exception(e);
				if (target.exists()) target.delete();
				if (log != null) log.warn("S3", "download of [" + bucketName + "/" + objectName + "] with the transfer manager failed (" + e.getMessage()
						+ "), falling back to a single request download");
				return false;
			}
			if (log != null) log.debug("S3", "downloaded [" + bucketName + "/" + objectName + "] to [" + target + "] with the transfer manager");
			return true;
		}
		finally {
			client.release();
		}
	}

	private InputStream getInputStream(Resource res) throws IOException {
		BufferedInputStream bis = new BufferedInputStream(res.getInputStream());
		bis.mark(READ_LIMIT);
		return bis;
	}

	private InputStream getInputStream(File file) throws IOException {
		BufferedInputStream bis = new BufferedInputStream(new FileInputStream(file));
		bis.mark(1024 * 1024);
		return bis;
	}

	public Struct getMetaDataStructRaw(String bucketName, String objectName) throws S3Exception {
		Struct sct = CFMLEngineFactory.getInstance().getCreationUtil().createStruct();
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);

		sct.setEL("bucketName", bucketName);
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			if (Util.isEmpty(objectName)) {
				// TODO
			}
			if (objectName != null) {
				sct.setEL("objectName", objectName);

				HeadObjectResponse md = Checksums.readEnabled() ? headObjectWithChecksum(client, bucketName, objectName) : headObject(client, bucketName, objectName, null);
				if (log != null) log.debug("S3", "get meta data [" + bucketName + "/" + objectName + "]");

				Map<String, Object> rmd = MetaDataStructs.rawMetadata(md);
				Iterator<Entry<String, Object>> it = rmd.entrySet().iterator();
				Entry<String, Object> e;
				while (it.hasNext()) {
					e = it.next();
					sct.setEL(e.getKey().replace('-', '_'), e.getValue());
				}
				sct.setEL("lastModified", toDate(md.lastModified()));
				sct.setEL("metadata", MetaDataStructs.toMetadata(md));
				sct.setEL("headers", MetaDataStructs.toHeaders(md));
				if (Checksums.readEnabled()) Checksums.addTo(sct, md);

			}
		}
		finally {
			client.release();
		}
		// TODO better

		/*
		 * if (owner != null) { sct.put("owner", owner.getDisplayName()); sct.put("owner_id",
		 * owner.getId()); }
		 */
		return sct;
	}

	public Struct getMetaDataRaw(String bucketName, String objectName) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);
		S3Info info = getRaw(bucketName, objectName);
		if (info != null && !info.isVirtual()) {
			Struct data = info.getMetaData();
			// LDEV-7165: the listing does not contain checksums, read them with one HEAD request
			if (Checksums.readEnabled() && info.isFile()) {
				AmazonS3Client client = getAmazonS3(bucketName, null);
				try {
					Checksums.addTo(data, headObjectWithChecksum(client, bucketName, objectName));
				}
				catch (AwsServiceException ase) {
					throw toS3Exception(ase);
				}
				finally {
					client.release();
				}
			}
			return data;
		}
		// listObjects prefix lookup can miss a key that head/getObjectMetadata sees (eventual consistency)
		if (info == null && !Util.isEmpty(objectName)) {
			try {
				return getMetaDataStructRaw(bucketName, objectName);
			}
			catch (AwsServiceException ase) {
				throw toS3Exception(ase);
			}
		}
		throw new S3Exception("there is no physical object [" + bucketName + "/" + objectName + "]");
	}

	/**
	 * The metadata of an object with one HEAD request and nothing else: no ListObjects, no
	 * GetObjectAcl, no exists cache, and no GetBucketLocation when a region is configured or the region
	 * of the bucket is already known. So the call only needs s3:GetObject. The result has no acl, owner*
	 * and region keys, a "directory" (key prefix without an object) is not detected and is not found.
	 */
	public Struct getMetaDataLeanRaw(String bucketName, String objectName) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);
		if (Util.isEmpty(objectName)) throw new S3Exception("an object name is required to read the metadata without the ACL (acl=false)");

		// a configured region avoids GetBucketLocation, only without one toRegion falls back to it
		String region = null;
		Region cached = cache.bucketRegions.get(bucketName);
		if (cached != null && cached != RegionFactory.ERROR) region = toString(cached);
		else if (!Util.isEmpty(defaultRegion, true)) region = defaultRegion;

		AmazonS3Client client = getAmazonS3(bucketName, region);
		HeadObjectResponse omd;
		try {
			if (log != null) log.debug("S3", "head [" + bucketName + "/" + objectName + "] for meta data (without acl)");
			omd = Checksums.readEnabled() ? headObjectWithChecksum(client, bucketName, objectName) : headObject(client, bucketName, objectName, null);
		}
		catch (AwsServiceException se) {
			S3Exception e = toS3Exception(se);
			e.setLocation(bucketName, objectName);
			throw e;
		}
		finally {
			client.release();
		}

		Struct data = CFMLEngineFactory.getInstance().getCreationUtil().createStruct();
		data.setEL("bucketName", bucketName);
		data.setEL("objectName", objectName);
		if (omd.lastModified() != null) data.setEL("lastModified", toDate(omd.lastModified()));
		data.setEL("size", contentLength(omd));
		data.setEL("directory", Boolean.FALSE);
		data.setEL("file", Boolean.TRUE);
		data.setEL("exists", Boolean.TRUE);
		data.setEL("bucket", Boolean.FALSE);
		MetaDataStructs.addFlat(data, omd);
		if (omd.versionId() != null) data.setEL("versionId", omd.versionId());
		data.setEL("metadata", MetaDataStructs.toMetadata(omd));
		data.setEL("headers", MetaDataStructs.toHeaders(omd));
		if (Checksums.readEnabled()) Checksums.addTo(data, omd);
		return data;
	}

	public HeadObjectResponse getObjectMetadataRaw(String bucketName, String objectName) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			if (log != null) log.debug("S3", "get [" + bucketName + "/" + objectName + "] for meta data");
			return headObject(client, bucketName, objectName, null);
		}
		finally {
			client.release();
		}
	}

	public void setLastModifiedRaw(String bucketName, String objectName, long time) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);

		if (!Util.isEmpty(objectName)) {
			S3Info info = getRaw(bucketName, objectName);
			if (info == null || info.isVirtual()) throw new S3Exception("there is no object [" + objectName + "] in bucket [" + bucketName + "]");
			((StorageObjectWrapper) info).setLastModified(time);
		}
		// TDOD add for bucket?
	}

	public void setMetaDataRaw(String bucketName, String objectName, Struct metadata) throws PageException, S3Exception {
		setMetaDataRaw(bucketName, objectName, metadata, false);
	}

	/**
	 * @param merge if true, the existing user metadata is kept and the given entries are added to it (or
	 *            replace the entry with the same name), otherwise the user metadata is replaced
	 */
	public void setMetaDataRaw(String bucketName, String objectName, Struct metadata, boolean merge) throws PageException, S3Exception {
		Map<String, String> data = new HashMap<>();
		Iterator<Entry<Key, Object>> it = metadata.entryIterator();
		Entry<Key, Object> e;
		Cast cas = CFMLEngineFactory.getInstance().getCastUtil();
		while (it.hasNext()) {
			e = it.next();
			data.put(e.getKey().getString(), cas.toString(e.getValue()));
		}
		setMetaDataAsMapRaw(bucketName, objectName, data, merge);
	}

	/**
	 * Replaces the user metadata of an object with the given one. The system metadata of the object
	 * (Content-Type, Cache-Control, Content-Disposition, Content-Encoding, Content-Language, Expires,
	 * redirect location, server side encryption, storage class) and the ACL are kept, because the copy that
	 * is used to change the metadata would reset them otherwise. System headers that are part of the given
	 * metadata (for example "content-type") replace the current value of that header.
	 */
	public void setMetaDataAsMapRaw(String bucketName, String objectName, Map<String, String> metadata) throws S3Exception {
		setMetaDataAsMapRaw(bucketName, objectName, metadata, false);
	}

	/**
	 * Same as {@link #setMetaDataAsMapRaw(String, String, Map)}, but with merge=true the existing user metadata
	 * of the object is kept, the given entries are added to it and replace an existing entry with the same
	 * name.
	 */
	public void setMetaDataAsMapRaw(String bucketName, String objectName, Map<String, String> metadata, boolean merge) throws S3Exception {

		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);

		if (Util.isEmpty(objectName)) throw new S3Exception("cannot set metadata for a bucket"); // TOOD possible?

		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			S3BucketWrapper bw = getRaw(bucketName);
			if (bw == null) throw new S3Exception("there is no bucket [" + bucketName + "]");

			// the current metadata, a folder can be stored with or without the trailing slash
			String on = objectName;
			HeadObjectResponse current;
			try {
				current = headObject(client, bucketName, on, null);
			}
			catch (AwsServiceException se) {
				if (!isNotFound(se)) throw toS3Exception(se);
				on = oppositeObjectName(objectName);
				try {
					current = headObject(client, bucketName, on, null);
				}
				catch (AwsServiceException ise) {
					if (isNotFound(ise)) {
						S3Info src = getRaw(bucketName, objectName);
						if (src != null && src.isVirtual()) throw new S3Exception("Cannot set meta data to a virtual folder", se);
					}
					throw toS3Exception(ise);
				}
			}

			// the system metadata is kept (the copy replaces all metadata)
			String contentType = current.contentType(), contentDisposition = current.contentDisposition(), contentEncoding = current.contentEncoding(),
					contentLanguage = current.contentLanguage(), cacheControl = current.cacheControl();
			Map<String, String> user = new TreeMap<String, String>(String.CASE_INSENSITIVE_ORDER);
			if (merge) user.putAll(MetaDataStructs.userMetadata(current));
			Iterator<Entry<String, String>> it = metadata.entrySet().iterator();
			Entry<String, String> e;
			String key;
			while (it.hasNext()) {
				e = it.next();
				key = toMetaDataKey(removeMetaDataPrefix(e.getKey()));
				if ("Content-Type".equals(key)) contentType = e.getValue();
				else if ("Content-Disposition".equals(key)) contentDisposition = e.getValue();
				else if ("Content-Encoding".equals(key)) contentEncoding = e.getValue();
				else if ("Content-Language".equals(key)) contentLanguage = e.getValue();
				else if ("Cache-Control".equals(key)) cacheControl = e.getValue();
				else user.put(key, e.getValue());
			}
			java.time.Instant expires = ObjectOptions.httpExpires(current);
			String redirect = current.websiteRedirectLocation();
			String storageClass = current.storageClassAsString();
			String kmsKeyId = current.ssekmsKeyId();
			String sse = Util.isEmpty(kmsKeyId) ? current.serverSideEncryptionAsString() : "aws:kms";
			Object acl = aclToKeep(client, bucketName, on);
			if (on.endsWith("/") && contentLength(current) == 0) {
				// a folder placeholder has no content, so it is written again (not every server can copy such an object onto itself)
				PutObjectRequest.Builder b = PutObjectRequest.builder().bucket(bucketName).key(on).overrideConfiguration(ovr());
				if (contentType != null) b.contentType(contentType);
				if (contentDisposition != null) b.contentDisposition(contentDisposition);
				if (contentEncoding != null) b.contentEncoding(contentEncoding);
				if (contentLanguage != null) b.contentLanguage(contentLanguage);
				if (cacheControl != null) b.cacheControl(cacheControl);
				if (expires != null) b.expires(expires);
				if (!user.isEmpty()) b.metadata(user);
				if (redirect != null) b.websiteRedirectLocation(redirect);
				if (sse != null) b.serverSideEncryption(sse);
				if (!Util.isEmpty(kmsKeyId)) b.ssekmsKeyId(kmsKeyId);
				if (!Util.isEmpty(storageClass)) b.storageClass(storageClass);
				if (acl != null) setACL(b, acl);
				PutObjectRequest por = b.build();
				RequestBody body = bytesBody(new byte[0], contentType);
				try {
					client.call(c -> c.putObject(por, body));
				}
				catch (AwsServiceException se) {
					throw toS3Exception(se);
				}
			}
			else {
				CopyObjectRequest.Builder b = CopyObjectRequest.builder().sourceBucket(bucketName).sourceKey(on).destinationBucket(bucketName).destinationKey(on)
						.metadataDirective(MetadataDirective.REPLACE).overrideConfiguration(ovr());
				if (contentType != null) b.contentType(contentType);
				if (contentDisposition != null) b.contentDisposition(contentDisposition);
				if (contentEncoding != null) b.contentEncoding(contentEncoding);
				if (contentLanguage != null) b.contentLanguage(contentLanguage);
				if (cacheControl != null) b.cacheControl(cacheControl);
				if (expires != null) b.expires(expires);
				if (!user.isEmpty()) b.metadata(user);
				if (redirect != null) b.websiteRedirectLocation(redirect);
				if (sse != null) b.serverSideEncryption(sse);
				if (!Util.isEmpty(kmsKeyId)) b.ssekmsKeyId(kmsKeyId);
				if (!Util.isEmpty(storageClass)) b.storageClass(storageClass);
				if (acl != null) setACL(b, acl);
				CopyObjectRequest request = b.build();
				try {
					client.call(c -> c.copyObject(request));
				}
				catch (AwsServiceException se) {
					throw toS3Exception(se);
				}
			}
			flushExists(bucketName, on);
		}
		finally {
			client.release();
		}
	}

	private static boolean isNotFound(AwsServiceException ase) {
		// a HEAD request has no body, so the error code is the status text and not "NoSuchKey"
		return ase.statusCode() == 404 || "NoSuchKey".equals(errorCode(ase));
	}

	/** copies the headers a REPLACE copy would reset from the current object */

	/**
	 * Keeps the ACL of the object in the copy. Nothing is set when the ACL is only the default (full control for
	 * the owner), this way buckets that do not allow ACLs (bucket owner enforced) are not sent an ACL they would
	 * reject. The common ACLs are sent as canned ACL (supported by all S3 compatible servers), everything else as
	 * the list of grants.
	 */
	/**
	 * @return the ACL of the object as a canned ACL or an access control list, null if the object has the default ACL or the ACL cannot
	 *         be read
	 */
	private Object aclToKeep(AmazonS3Client client, String bucketName, String objectName) {
		AccessControlPolicy acl;
		try {
			acl = getObjectAcl(client, bucketName, objectName);
		}
		catch (AwsServiceException ase) {
			// servers without ACL support, or a user that is not allowed to read the ACL: the copy then
			// behaves like before and the object gets the default ACL
			if (ase.statusCode() == 501 || ase.statusCode() == 403) {
				if (log != null) log.warn("S3", "could not read the ACL of [" + bucketName + "/" + objectName + "], the ACL is not kept: " + legacyMessage(ase));
				return null;
			}
			throw ase;
		}
		if (acl == null) return null;
		String ownerId = acl.owner() == null ? null : acl.owner().id();
		boolean other = false, allRead = false, allWrite = false, authRead = false;
		for (Grant grant: acl.grants()) {
			Grantee grantee = grant.grantee();
			Permission permission = grant.permission();
			String id = grantee == null ? null : AccessControlListUtil.identifier(grantee);
			if (permission == Permission.FULL_CONTROL && grantee.type() == Type.CANONICAL_USER && ownerId != null && ownerId.equals(id)) continue;
			if (permission == Permission.READ && AccessControlListUtil.GROUP_ALL_USERS.equals(id)) allRead = true;
			else if (permission == Permission.WRITE && AccessControlListUtil.GROUP_ALL_USERS.equals(id)) allWrite = true;
			else if (permission == Permission.READ && AccessControlListUtil.GROUP_AUTHENTICATED_USERS.equals(id)) authRead = true;
			else other = true;
		}
		if (!other && !allRead && !allWrite && !authRead) return null; // default ACL
		if (!other && allRead && allWrite && !authRead) return "public-read-write";
		else if (!other && allRead && !allWrite && !authRead) return "public-read";
		else if (!other && authRead && !allRead && !allWrite) return "authenticated-read";
		return acl;
	}

	/**
	 * The SDK adds the prefix "x-amz-meta-" to the name of every user metadata entry when it sends it, so
	 * a name that already has the prefix (as header name) would get it twice.
	 */
	private static String removeMetaDataPrefix(String key) throws S3Exception {
		if (key != null && key.regionMatches(true, 0, USER_METADATA_PREFIX, 0, USER_METADATA_PREFIX.length())) {
			key = key.substring(USER_METADATA_PREFIX.length());
			if (key.trim().isEmpty()) throw new S3Exception("the name of a metadata entry cannot be empty, it is only the prefix [" + USER_METADATA_PREFIX + "]");
		}
		return key;
	}

	private String toMetaDataKey(String key) {
		if (key.equalsIgnoreCase("cache-control")) return "Cache-Control";
		if (key.equalsIgnoreCase("cache_control")) return "Cache-Control";
		if (key.equalsIgnoreCase("cache control")) return "Cache-Control";
		if (key.equalsIgnoreCase("cachecontrol")) return "Cache-Control";

		if (key.equalsIgnoreCase("content-disposition")) return "Content-Disposition";
		if (key.equalsIgnoreCase("content_disposition")) return "Content-Disposition";
		if (key.equalsIgnoreCase("content disposition")) return "Content-Disposition";
		if (key.equalsIgnoreCase("contentdisposition")) return "Content-Disposition";

		if (key.equalsIgnoreCase("content-encoding")) return "Content-Encoding";
		if (key.equalsIgnoreCase("content_encoding")) return "Content-Encoding";
		if (key.equalsIgnoreCase("content encoding")) return "Content-Encoding";
		if (key.equalsIgnoreCase("contentencoding")) return "Content-Encoding";

		if (key.equalsIgnoreCase("content-language")) return "Content-Language";
		if (key.equalsIgnoreCase("content_language")) return "Content-Language";
		if (key.equalsIgnoreCase("content language")) return "Content-Language";
		if (key.equalsIgnoreCase("contentlanguage")) return "Content-Language";

		if (key.equalsIgnoreCase("content-length")) return "Content-Length";
		if (key.equalsIgnoreCase("content_length")) return "Content-Length";
		if (key.equalsIgnoreCase("content length")) return "Content-Length";
		if (key.equalsIgnoreCase("contentlength")) return "Content-Length";

		if (key.equalsIgnoreCase("content-md5")) return "Content-MD5";
		if (key.equalsIgnoreCase("content_md5")) return "Content-MD5";
		if (key.equalsIgnoreCase("content md5")) return "Content-MD5";
		if (key.equalsIgnoreCase("contentmd5")) return "Content-MD5";

		if (key.equalsIgnoreCase("content-type")) return "Content-Type";
		if (key.equalsIgnoreCase("content_type")) return "Content-Type";
		if (key.equalsIgnoreCase("content type")) return "Content-Type";
		if (key.equalsIgnoreCase("contenttype")) return "Content-Type";

		if (key.equalsIgnoreCase("last-modified")) return "Last-Modified";
		if (key.equalsIgnoreCase("last_modified")) return "Last-Modified";
		if (key.equalsIgnoreCase("last modified")) return "Last-Modified";
		if (key.equalsIgnoreCase("lastmodified")) return "Last-Modified";

		if (key.equalsIgnoreCase("md5_hash")) return "md5-hash";
		if (key.equalsIgnoreCase("md5_hash")) return "md5-hash";
		if (key.equalsIgnoreCase("md5_hash")) return "md5-hash";
		if (key.equalsIgnoreCase("md5_hash")) return "md5-hash";

		if (key.equalsIgnoreCase("date")) return "Date";
		if (key.equalsIgnoreCase("etag")) return "ETag";

		return key;
	}

	public void addAccessControlListRaw(String bucketName, String objectName, Object objACL) throws S3Exception, PageException {
		checkDirectoryBucketACL(rb(bucketName), objACL == null ? "" : objACL);
		AmazonS3Client client = getAmazonS3(bucketName, null);
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);
		AccessControlPolicy current = getACL(client, bucketName, objectName, false);
		List<Grant> grants = new ArrayList<Grant>(current.grants());
		for (Grant g: AccessControlListUtil.toGrantAndPermissions(objACL)) {
			grants.add(g);
		}
		AccessControlPolicy acl = current.toBuilder().grants(grants).build();

		try {
			if (Util.isEmpty(objectName, true)) {
				setBucketAcl(client, bucketName, acl);
				if (log != null) log.debug("S3", "added ACL to bucket [" + bucketName + "]");
			}
			else {
				setObjectAcl(client, bucketName, objectName, acl);
				if (log != null) log.debug("S3", "added ACL to [" + bucketName + "/" + objectName + "]");
			}
		}
		catch (AwsServiceException se) {
			if (!Util.isEmpty(objectName, true) && "NoSuchKey".equals(errorCode(se))) {
				try {
					setObjectAcl(client, bucketName, oppositeObjectName(objectName), acl);
					if (log != null) log.debug("S3", "added ACL to [" + bucketName + "/" + objectName + "]");
					return;
				}
				catch (AwsServiceException ise) {
					S3Info src = getRaw(bucketName, objectName);
					if (src.isVirtual()) {
						throw new S3Exception("Cannot set Access Control List to a virtual folder", se);
					}
					throw toS3Exception(ise);
				}
			}
			throw toS3Exception(se);
		}
		finally {
			client.release();
		}
	}

	public void setAccessControlListRaw(AmazonS3Client client, String bucketName, String objectName, Object objACL) throws S3Exception {
		checkDirectoryBucketACL(bucketName, objACL == null ? "" : objACL);
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);

		boolean externalClient = true;
		if (client == null) {
			client = getAmazonS3(bucketName, null);
			externalClient = false;
		}

		Object newACL = AccessControlListUtil.toAccessControlList(objACL);
		AccessControlPolicy oldACL = getACL(client, bucketName, objectName, true);
		if (newACL instanceof AccessControlPolicy) {
			Owner aclOwner = oldACL != null ? oldACL.owner() : client.listBuckets().owner();
			newACL = ((AccessControlPolicy) newACL).toBuilder().owner(aclOwner).build();
		}

		try {
			if (!Util.isEmpty(objectName)) {
				setObjectAcl(client, bucketName, objectName, newACL);
				if (log != null) log.debug("S3", "added ACL to [" + bucketName + "/" + objectName + "]");
			}
			else {
				setBucketAcl(client, bucketName, newACL);
				if (log != null) log.debug("S3", "added ACL to [" + bucketName + "]");
			}

		}
		catch (AwsServiceException se) {
			if ("NoSuchKey".equals(errorCode(se))) { // we know at this point objectname is not empty, so we do not have to check that
				try {
					setObjectAcl(client, bucketName, oppositeObjectName(objectName), newACL);
					if (log != null) log.debug("S3", "added ACL to [" + bucketName + "/" + objectName + "]");
					return;
				}
				catch (AwsServiceException ise) {
					S3Info src = getRaw(bucketName, objectName);
					if (src.isVirtual()) {
						throw new S3Exception("Cannot set Access Control List to a virtual folder", se);
					}

					throw toS3Exception(ise);
				}
			}
			throw toS3Exception(se);
		}
		finally {
			if (!externalClient) client.release();
		}

	}

	public Array getAccessControlListRaw(String bucketName, String objectName) throws S3Exception {
		AccessControlPolicy acl = getACL(null, bucketName, objectName, false);
		if (log != null) log.debug("S3", "get ACL for [" + bucketName + "/" + objectName + "]");
		return AccessControlListUtil.toArray(acl.grants());
	}

	private AccessControlPolicy getACL(AmazonS3Client client, String bucketName, String objectName, boolean returnNullWhenAccessDenied) throws S3Exception {
		bucketName = improveBucketName(bucketName);
		objectName = improveObjectName(objectName);
		String key = toKey(bucketName, objectName);
		ValidUntilElement<AccessControlPolicy> vuacl = cache.accessControlLists.get(key);
		if (vuacl != null && isFresh(vuacl.cachedAt)) return vuacl.element;
		boolean externalClient = true;
		if (client == null) {
			client = getAmazonS3(bucketName, null);
			externalClient = false;
		}

		try {
			if (Util.isEmpty(objectName)) return getBucketAcl(client, bucketName);
			return getObjectAcl(client, bucketName, objectName);
		}
		catch (AwsServiceException se) {
			if (returnNullWhenAccessDenied && "AccessDenied".equals(errorCode(se))) {
				return null;
			}
			else if ("NoSuchKey".equals(errorCode(se))) { // we know at this point objectname is not empty, so we do not have to check that
				try {
					return getObjectAcl(client, bucketName, oppositeObjectName(objectName));
				}
				catch (AwsServiceException ise) {
					if (returnNullWhenAccessDenied && "AccessDenied".equals(errorCode(ise))) {
						return null;
					}
					throw toS3Exception(ise);
				}
			}
			throw toS3Exception(se);
		}
		finally {
			if (!externalClient) client.release();
		}
	}

	private String toContentType(String mimeType, Charset charset, String defaultValue) {
		if (!Util.isEmpty(mimeType)) {
			return charset != null ? mimeType + "; charset=" + charset.toString() : mimeType;
		}
		return defaultValue;
	}

	public URL urlRaw(String bucketName, String objectName, long time) throws S3Exception {
		AmazonS3Client client = getAmazonS3(bucketName, null);
		try {
			return client.presign(SdkHttpMethod.GET, bucketName, objectName, new Date(System.currentTimeMillis() + time), null, null);
		}
		finally {
			client.release();
		}
	}

	private AmazonS3Client getAmazonS3(String bucketName, String strRegion) throws S3Exception {
		return getAmazonS3(bucketName, strRegion, this.pathStyleAccess);
	}

	private AmazonS3Client getAmazonS3(String bucketName, String strRegion, Boolean pathStyleAccess) throws S3Exception {
		// LDEV-7042: empty credentials are allowed; AmazonS3Client uses the AWS default credentials provider chain
		Region region = toRegion(bucketName, strRegion);

		return AmazonS3Client.get(accessKeyId, secretAccessKey, host, region, liveTimeout, pathStyleAccess, ssl, httpPool, log);
	}

	public Region getBucketRegionRaw(String bucketName, boolean loadIfNecessary) throws S3Exception {
		if (log != null) log.debug("S3", "get region for bucket  [" + bucketName + "]");
		bucketName = improveBucketName(bucketName);
		Region r = cache.bucketRegions.get(bucketName);

		if (r != null) {
			if (r == RegionFactory.ERROR) return null;
			return r;
		}
		r = null;
		if (loadIfNecessary) {
			AmazonS3Client client = getAmazonS3(null, null);
			try {
				r = RegionFactory.getInstance(getBucketLocation(client, bucketName));
				cache.bucketRegions.put(bucketName, r);
			}
			catch (AwsServiceException ase) {
				if ("NoSuchBucket".equals(errorCode(ase))) {
					return null;
				}
				if (log != null) log.error("s3", "failed to load region", ase);

				// could be AccessDenied
				cache.bucketRegions.put(bucketName, RegionFactory.ERROR);
				return null;

			}
			finally {
				client.release();
			}
		}
		return r;
	}

	private Region toRegion(String bucketName, String strRegion) throws S3Exception {
		if (!Util.isEmpty(strRegion, true)) {
			return RegionFactory.getInstance(strRegion);
		}
		if (!Util.isEmpty(bucketName)) {
			Region cached = cache.bucketRegions.get(improveBucketName(bucketName));
			if (cached != null && cached != RegionFactory.ERROR) return cached;
		}
		// Custom S3-compatible endpoint: configured or host-derived region is authoritative
		if (isCustomEndpoint(host) && !Util.isEmpty(defaultRegion, true)) {
			return RegionFactory.getInstance(defaultRegion);
		}
		if (!Util.isEmpty(bucketName)) {
			return getBucketRegionRaw(bucketName, true);
		}
		if (!Util.isEmpty(defaultRegion, true)) {
			return RegionFactory.getInstance(defaultRegion);
		}
		return null;
	}

	static boolean isCustomEndpoint(String host) {
		return !Util.isEmpty(host, true) && !host.equalsIgnoreCase(DEFAULT_HOST);
	}

	public static String toString(Region region) {
		return region.getName(); // WASABi does not work with toString()
	}

	/**
	 * the canned ACLs, the value as S3 expects it in the x-amz-acl header
	 */
	public static final String CANNED_ACL_LIST = "private, public-read, public-read-write, authenticated-read, aws-exec-read, bucket-owner-read, bucket-owner-full-control, log-delivery-write";

	public static String toACL(String acl, String defaultValue) {
		if (acl == null) return defaultValue;

		// case insensitive, "-", " ", "_" or no separator between the words
		StringBuilder sb = new StringBuilder(acl.length());
		char c;
		for (int i = 0; i < acl.length(); i++) {
			c = acl.charAt(i);
			if (c == '-' || c == ' ' || c == '_') continue;
			sb.append(Character.toLowerCase(c));
		}
		switch (sb.toString().trim()) {
		case "private":
			return "private";
		case "publicread":
			return "public-read";
		case "publicreadwrite":
			return "public-read-write";
		case "authenticatedread":
		case "authenticateread":
			return "authenticated-read";
		case "awsexecread":
			return "aws-exec-read";
		case "bucketownerread":
			return "bucket-owner-read";
		case "bucketownerfullcontrol":
			return "bucket-owner-full-control";
		case "logdeliverywrite":
			return "log-delivery-write";
		}
		return defaultValue;
	}

	public static String toACL(String acl) throws S3Exception {
		String cacl = toACL(acl, null);
		if (cacl != null) return cacl;
		throw new S3Exception("cannot convert [" + acl + "] to a valid access control list, valid values are [" + CANNED_ACL_LIST + "]");
	}

	public static String toACL(Properties prop, String defaultValue) {
		try {
			Method m = prop.getClass().getMethod("getACL", new Class[0]);
			String str = CFMLEngineFactory.getInstance().getCastUtil().toString(m.invoke(prop, new Object[0]), null);
			if (Util.isEmpty(str)) return defaultValue;
			return toACL(str, defaultValue);
		}
		catch (Exception e) {}
		return defaultValue;
	}

	private List<ObjectIdentifier> toObjectKeyAndVersions(List<S3Object> summeries) {
		List<ObjectIdentifier> trg = new ArrayList<>();
		for (S3Object s: summeries) {
			trg.add(ObjectIdentifier.builder().key(s.key()).build());
		}
		return trg;
	}

	private List<ObjectIdentifier> toObjectKeyAndVersions(List<S3Object> summeries, long maxAge) {

		if (maxAge <= 0) return toObjectKeyAndVersions(summeries);
		List<ObjectIdentifier> trg = new ArrayList<>();
		long now = System.currentTimeMillis();
		for (S3Object s: summeries) {
			if (now > (s.lastModified().toEpochMilli() + maxAge)) trg.add(ObjectIdentifier.builder().key(s.key()).build());
		}
		return trg;
	}

	private ObjectIdentifier[] toObjectKeyAndVersions(List<S3Info> src, String ignoreKey) {
		List<ObjectIdentifier> trg = new ArrayList<ObjectIdentifier>();
		Iterator<S3Info> it = src.iterator();
		S3Info info;
		while (it.hasNext()) {
			info = it.next();
			if (ignoreKey != null && info.getName().equals(ignoreKey)) continue;
			trg.add(ObjectIdentifier.builder().key(info.getName()).build());
		}
		return trg.toArray(new ObjectIdentifier[trg.size()]);
	}

	public S3Exception toS3Exception(Exception e) {
		if (e instanceof AwsServiceException) return toS3Exception((AwsServiceException) e);
		S3Exception s3e = new S3Exception(e.getClass().getName() + ":" + e.getMessage());
		s3e.initCause(e);
		s3e.setStackTrace(e.getStackTrace());
		return s3e;
	}

	private S3Exception toS3Exception(AwsServiceException se) {
		return toS3Exception(se, null, null);
	}

	/** LDEV-7163: a failed condition of a write (412, 409) gets a clear message */
	private S3Exception toS3Exception(AwsServiceException se, String bucketName, String objectName) {
		if (se instanceof software.amazon.awssdk.services.s3.model.S3Exception && bucketName != null) {
			S3Exception ce = WriteConditions.toConditionError((software.amazon.awssdk.services.s3.model.S3Exception) se, bucketName, objectName);
			if (ce != null) return ce;
		}
		return toS3Exception(se, null);
	}

	/**
	 * the message starts as before ("could not copy [...] to [...]") and is followed by the details of
	 * the response, so the reason (NoSuchKey, AccessDenied, ...) is part of the message
	 */
	private static S3Exception copyFailed(String message, AwsServiceException se) {
		S3Exception cause = toS3Exception(se, null);
		S3Exception s3e = new S3Exception(message + ";" + cause.getMessage(), se);
		s3e.setStackTrace(se.getStackTrace());
		return s3e;
	}

	private static S3Exception notFound(String message, String bucketName, String objectName) {
		S3Exception s3e = new S3Exception(message);
		s3e.setStatusCode(404);
		s3e.setErrorCode("NotFound");
		s3e.setLocation(bucketName, objectName);
		return s3e;
	}

	public static S3Exception toS3Exception(AwsServiceException se, String detail) {
		String msg = errorMessage(se);
		if (Util.isEmpty(msg, true)) msg = legacyMessage(se);
		if (msg.equals("'")) msg = "";
		long proposedSize = 0;
		{
			String raw = errorResponseXml(se);

			// TODO read all tags dynamically and provide as a Map

			// extract message
			{
				int startIndex = raw == null ? -1 : raw.indexOf("<Message>");
				if (startIndex != -1) {
					startIndex += 9;
					int endIndex = raw.indexOf("</Message>");
					if (endIndex > startIndex) {
						String xmlMsg = raw.substring(startIndex, endIndex);
						if (!Util.isEmpty(xmlMsg, true) && !xmlMsg.equals(msg)) {
							if (!Util.isEmpty(msg, true)) msg += ";" + xmlMsg;
							else msg = xmlMsg;
							;
						}
					}
				}
			}

			// extract ProposedSize
			{
				int startIndex = raw == null ? -1 : raw.indexOf("<ProposedSize>");
				if (startIndex != -1) {
					startIndex += 14;
					int endIndex = raw.indexOf("</ProposedSize>");
					if (endIndex > startIndex) {
						String xmlProposedSize = raw.substring(startIndex, endIndex);
						if (!Util.isEmpty(xmlProposedSize, true)) {

							try {
								proposedSize = CFMLEngineFactory.getInstance().getCastUtil().toLongValue(xmlProposedSize, proposedSize);
							}
							catch (Exception e) {
								try {
									proposedSize = Long.parseLong(xmlProposedSize.trim());
								}
								catch (Exception ee) {}
							}
						}
					}
				}
			}

		}

		// local message
		String lm = legacyMessage(se);
		if (!Util.isEmpty(lm, true) && lm.equals(msg)) msg += ";" + lm;

		// error code
		String ec = errorCode(se);
		if (!Util.isEmpty(ec, true)) msg += ";error-code:" + ec;

		// detail
		if (!Util.isEmpty(detail, true)) msg += ";" + detail;

		// addional details
		{
			Map<String, String> map = additionalDetails(se);
			if (map != null) {
				for (Entry<String, String> e: map.entrySet()) {
					msg += ";" + e.getKey() + ":" + e.getValue();
				}
			}
		}

		S3Exception s3e = new S3Exception(msg);
		s3e.initCause(se);
		s3e.setStackTrace(se.getStackTrace());
		s3e.setServiceDetails(se);
		s3e.setErrorCode(ec);
		if (proposedSize > 0) s3e.setProposedSize(proposedSize);
		return s3e;
	}

	/**
	 * an ETag without the surrounding quotes (as SDK v1 returned it)
	 */
	/**
	 * one page of a listing (ListObjectsV2), the next page with the continuation token of the response set on the
	 * builder
	 */
	static ListObjectsV2Response listObjects(AmazonS3Client client, ListObjectsV2Request.Builder b) {
		ListObjectsV2Request req = b.overrideConfiguration(ovr()).build();
		return client.call(c -> c.listObjectsV2(req));
	}

	/**
	 * all buckets of the account and its owner (all pages)
	 */

	/**
	 * the metadata of an object (HEAD), versionId null for the latest version
	 */
	/**
	 * the content of an object, versionId and range (for example "bytes=0-99") can be null
	 */
	static ResponseInputStream<GetObjectResponse> getObject(AmazonS3Client client, String bucketName, String objectName, String versionId, String range) {
		return client.call(c -> c.getObject(b -> b.bucket(bucketName).key(objectName).versionId(versionId).range(range).overrideConfiguration(ovr())));
	}

	static HeadObjectResponse headObject(AmazonS3Client client, String bucketName, String objectName, String versionId) {
		return client.call(c -> c.headObject(b -> b.bucket(bucketName).key(objectName).versionId(versionId).overrideConfiguration(ovr())));
	}

	/** LDEV-7165: HEAD that asks for the stored checksum (x-amz-checksum-mode: ENABLED) */
	private static HeadObjectResponse headObjectWithChecksum(AmazonS3Client client, String bucketName, String objectName) {
		return client.call(c -> c.headObject(b -> b.bucket(bucketName).key(objectName).checksumMode(software.amazon.awssdk.services.s3.model.ChecksumMode.ENABLED)
				.overrideConfiguration(ovr())));
	}

	static void deleteBucket(AmazonS3Client client, String bucketName) {
		client.call(c -> c.deleteBucket(b -> b.bucket(bucketName).overrideConfiguration(ovr())));
	}

	static void deleteObject(AmazonS3Client client, String bucketName, String objectName, String versionId) {
		client.call(c -> c.deleteObject(b -> b.bucket(bucketName).key(objectName).versionId(versionId).overrideConfiguration(ovr())));
	}

	/**
	 * deletes the objects with one request, fails (as SDK v1 did) when one of them could not be deleted
	 */
	static void deleteObjects(AmazonS3Client client, String bucketName, List<ObjectIdentifier> keys, boolean quiet) throws S3Exception {
		DeleteObjectsRequest req = DeleteObjectsRequest.builder().bucket(bucketName).delete(d -> d.objects(keys).quiet(quiet)).overrideConfiguration(ovr()).build();
		DeleteObjectsResponse rsp = client.call(c -> c.deleteObjects(req));
		if (rsp.hasErrors() && !rsp.errors().isEmpty()) {
			S3Exception e = new S3Exception("One or more objects could not be deleted");
			e.setStatusCode(rsp.sdkHttpResponse().statusCode());
			throw e;
		}
	}

	/**
	 * the region of a bucket as SDK v1 returned it ("US" for us-east-1, "eu-west-1" for the legacy "EU")
	 */
	static String getBucketLocation(AmazonS3Client client, String bucketName) {
		String loc = client.call(c -> c.getBucketLocation(b -> b.bucket(bucketName).overrideConfiguration(ovr()))).locationConstraintAsString();
		if (loc == null || loc.isEmpty() || "null".equals(loc)) return "US";
		if ("EU".equals(loc)) return "eu-west-1";
		return loc;
	}

	/**
	 * sets the ACL of a bucket, a canned ACL (String) or an AccessControlPolicy
	 */
	static void setBucketAcl(AmazonS3Client client, String bucketName, Object acl) {
		if (acl instanceof AccessControlPolicy) client.call(c -> c.putBucketAcl(b -> b.bucket(bucketName).accessControlPolicy((AccessControlPolicy) acl).overrideConfiguration(ovr())));
		else client.call(c -> c.putBucketAcl(b -> b.bucket(bucketName).acl((String) acl).overrideConfiguration(ovr())));
	}

	/**
	 * sets the ACL of an object, a canned ACL (String) or an AccessControlPolicy
	 */
	static void setObjectAcl(AmazonS3Client client, String bucketName, String objectName, Object acl) {
		if (acl instanceof AccessControlPolicy)
			client.call(c -> c.putObjectAcl(b -> b.bucket(bucketName).key(objectName).accessControlPolicy((AccessControlPolicy) acl).overrideConfiguration(ovr())));
		else client.call(c -> c.putObjectAcl(b -> b.bucket(bucketName).key(objectName).acl((String) acl).overrideConfiguration(ovr())));
	}

	static long contentLength(HeadObjectResponse md) {
		return md.contentLength() == null ? 0L : md.contentLength().longValue();
	}

	/**
	 * the metadata of a copy that replaces it, for the multipart upload of a multipart copy
	 */
	private static void metadataOf(CopyObjectRequest cor, CreateMultipartUploadRequest.Builder b) {
		if (cor.contentType() != null) b.contentType(cor.contentType());
		if (cor.cacheControl() != null) b.cacheControl(cor.cacheControl());
		if (cor.contentDisposition() != null) b.contentDisposition(cor.contentDisposition());
		if (cor.contentEncoding() != null) b.contentEncoding(cor.contentEncoding());
		if (cor.contentLanguage() != null) b.contentLanguage(cor.contentLanguage());
		if (cor.expires() != null) b.expires(cor.expires());
		if (cor.hasMetadata() && !cor.metadata().isEmpty()) b.metadata(cor.metadata());
		if (cor.websiteRedirectLocation() != null) b.websiteRedirectLocation(cor.websiteRedirectLocation());
		if (cor.serverSideEncryption() != null) b.serverSideEncryption(cor.serverSideEncryptionAsString());
		if (cor.ssekmsKeyId() != null) b.ssekmsKeyId(cor.ssekmsKeyId());
		if (cor.storageClass() != null) b.storageClass(cor.storageClassAsString());
	}

	/**
	 * completes a multipart upload, the parts sorted by their number
	 */
	static CompleteMultipartUploadResponse completeMultipartUpload(AmazonS3Client client, String bucketName, String objectName, String uploadId, List<CompletedPart> parts) {
		List<CompletedPart> sorted = new ArrayList<CompletedPart>(parts);
		sorted.sort((a, b) -> Integer.compare(a.partNumber(), b.partNumber()));
		return client.call(c -> c.completeMultipartUpload(b -> {
			b.bucket(bucketName).key(objectName).uploadId(uploadId).multipartUpload(m -> m.parts(sorted)).overrideConfiguration(ovr());
			WriteConditions.apply(b); // LDEV-7163: the condition of a write is checked when the upload is completed
		}));
	}

	static void abortMultipartUpload(AmazonS3Client client, String bucketName, String objectName, String uploadId) {
		client.call(c -> c.abortMultipartUpload(b -> b.bucket(bucketName).key(objectName).uploadId(uploadId).overrideConfiguration(ovr())));
	}

	/**
	 * like SDK v1: a bucket exists if its ACL can be read, the access is denied or the bucket is in another region
	 */
	static boolean doesBucketExist(AmazonS3Client client, String bucketName) {
		try {
			getBucketAcl(client, bucketName);
			return true;
		}
		catch (AwsServiceException ase) {
			if (ase.statusCode() == 301 || ase.statusCode() == 403) return true;
			if (ase.statusCode() == 404) return false;
			throw ase;
		}
	}

	static AccessControlPolicy getBucketAcl(AmazonS3Client client, String bucketName) {
		GetBucketAclResponse r = client.call(c -> c.getBucketAcl(b -> b.bucket(bucketName).overrideConfiguration(ovr())));
		return AccessControlPolicy.builder().owner(r.owner()).grants(r.grants()).build();
	}

	static AccessControlPolicy getObjectAcl(AmazonS3Client client, String bucketName, String objectName) {
		GetObjectAclResponse r = client.call(c -> c.getObjectAcl(b -> b.bucket(bucketName).key(objectName).overrideConfiguration(ovr())));
		return AccessControlPolicy.builder().owner(r.owner()).grants(r.grants()).build();
	}

	static Date toDate(java.time.Instant i) {
		return i == null ? null : Date.from(i);
	}

	/**
	 * the versions and the delete markers of a listing, in the order S3 lists them (by key, the latest first), the delete
	 * markers as versions without size, eTag and storage class
	 */
	static List<ObjectVersion> versions(ListObjectVersionsResponse r) {
		if (r.deleteMarkers().isEmpty()) return r.versions();
		List<ObjectVersion> all = new ArrayList<ObjectVersion>(r.versions().size() + r.deleteMarkers().size());
		all.addAll(r.versions());
		for (DeleteMarkerEntry d: r.deleteMarkers()) {
			all.add(ObjectVersion.builder().key(d.key()).versionId(d.versionId()).isLatest(d.isLatest()).lastModified(d.lastModified()).owner(d.owner()).build());
		}
		all.sort((a, b) -> {
			int c = a.key().compareTo(b.key());
			if (c != 0) return c;
			boolean la = Boolean.TRUE.equals(a.isLatest()), lb = Boolean.TRUE.equals(b.isLatest());
			if (la != lb) return la ? -1 : 1;
			if (a.lastModified() == null || b.lastModified() == null) return 0;
			return b.lastModified().compareTo(a.lastModified());
		});
		return all;
	}

	/**
	 * the delete markers of a listing (versions() returns them as versions without eTag, size and storage class)
	 */
	static boolean isDeleteMarker(ObjectVersion v) {
		return v.size() == null && v.eTag() == null;
	}

	private static final String RESPONSE_HEADER_CONTENT_TYPE = "response-content-type";
	private static final String RESPONSE_HEADER_CONTENT_LANGUAGE = "response-content-language";
	private static final String RESPONSE_HEADER_EXPIRES = "response-expires";
	private static final String RESPONSE_HEADER_CACHE_CONTROL = "response-cache-control";
	private static final String RESPONSE_HEADER_CONTENT_DISPOSITION = "response-content-disposition";
	private static final String RESPONSE_HEADER_CONTENT_ENCODING = "response-content-encoding";

	public static String removeQuotes(String s) {
		if (s == null) return null;
		s = s.trim();
		if (s.startsWith("\"")) s = s.substring(1);
		if (s.endsWith("\"")) s = s.substring(0, s.length() - 1);
		return s;
	}

	public static String improveBucketName(String bucketName) throws S3Exception {
		if (bucketName.startsWith("/")) bucketName = bucketName.substring(1);
		if (bucketName.endsWith("/")) bucketName = bucketName.substring(0, bucketName.length() - 1);
		if (bucketName.indexOf('/') != -1) throw new S3Exception("invalid bucket name [" + bucketName + "]");
		return bucketName;
	}

	public static String improveObjectName(String objectName) {
		if (objectName == null) return null;
		if (objectName.startsWith("/")) objectName = objectName.substring(1);
		return objectName;
	}

	public static String improveObjectName(String objectName, boolean directory) {
		if (objectName == null) objectName = "";
		if (objectName.startsWith("/")) objectName = objectName.substring(1);
		if (directory) {
			if (!objectName.endsWith("/")) objectName = objectName + "/";
		}
		else if (objectName.endsWith("/")) objectName = objectName.substring(0, objectName.length() - 1);
		return objectName;
	}

	private static String oppositeObjectName(String objectName) {
		if (objectName.endsWith("/")) return improveObjectName(objectName, false);
		return improveObjectName(objectName, true);
	}

	public static String improveLocation(String location) {
		if (location == null) return location;
		location = location.toLowerCase().trim();
		if ("usa".equals(location)) return "us";
		if ("u.s.".equals(location)) return "us";
		if ("u.s.a.".equals(location)) return "us";
		if ("united states of america".equals(location)) return "us";

		if ("europe.".equals(location)) return "eu";
		if ("euro.".equals(location)) return "eu";
		if ("e.u.".equals(location)) return "eu";

		if ("usa-west".equals(location)) return "us-west";

		return location;
	}

	public static byte[] max1000(File file) throws IOException {
		FileInputStream in = new FileInputStream(file);
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		try {
			final byte[] buffer = new byte[1000];
			int len;
			if ((len = in.read(buffer)) != -1) out.write(buffer, 0, len);
		}
		finally {
			Util.closeEL(in, out);
		}
		return out.toByteArray();
	}

	public static byte[] max1000(Resource res) throws IOException {
		InputStream in = res.getInputStream();
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		try {
			final byte[] buffer = new byte[1000];
			int len;
			if ((len = in.read(buffer)) != -1) out.write(buffer, 0, len);
		}
		finally {
			Util.closeEL(in, out);
		}
		return out.toByteArray();
	}

	public static Object getToken(String key) {
		Object newLock = new Object();
		Object lock = tokens.putIfAbsent(key, newLock);
		if (lock == null) {
			lock = newLock;
		}
		return lock;
	}



	/**
	 * the request timeout and, for an access control list (not a canned ACL), its x-amz-grant-* headers
	 */
	private static PutObjectRequest putRequest(String bucketName, String objectName, String contentType, ObjectOptions opts, Object acl) throws S3Exception {
		PutObjectRequest.Builder b = PutObjectRequest.builder().bucket(bucketName).key(objectName).overrideConfiguration(ovr());
		if (contentType != null) b.contentType(contentType);
		if (opts != null) opts.applyTo(b);
		if (acl != null) setACL(b, acl);
		WriteConditions.apply(b); // LDEV-7163
		Checksums.apply(b); // LDEV-7165
		return b.build();
	}

	/**
	 * the content of a byte array without copying it, the SDK can read it again on a retry
	 */
	private static RequestBody bytesBody(byte[] data, String contentType) {
		return RequestBody.fromContentProvider(ContentStreamProvider.fromByteArrayUnsafe(data), data.length, contentType == null ? "application/octet-stream" : contentType);
	}

	private static AwsRequestOverrideConfiguration ovrACL(Object acl) {
		if (acl instanceof AccessControlPolicy) return ovr(AccessControlListUtil.toGrantHeaders(((AccessControlPolicy) acl).grants()));
		return ovr();
	}

	/**
	 * LDEV-7166: S3 Express One Zone directory buckets (names ending in "--x-s3") do not support ACLs
	 */
	static boolean isDirectoryBucket(String bucketName) {
		if (bucketName == null) return false;
		String b = bucketName.trim();
		while (b.endsWith("/")) b = b.substring(0, b.length() - 1);
		return b.toLowerCase().endsWith("--x-s3");
	}

	public static void checkDirectoryBucketACL(String bucketName, Object acl) throws S3Exception {
		if (acl != null && isDirectoryBucket(bucketName)) {
			throw new S3Exception("ACLs are not supported on the directory bucket [" + bucketName + "] (S3 Express One Zone)");
		}
	}

	private static void setACL(PutObjectRequest.Builder b, Object acl) throws S3Exception {
		checkDirectoryBucketACL(b.build().bucket(), acl);
		if (acl instanceof String) b.acl((String) acl);
		b.overrideConfiguration(ovrACL(acl));
	}

	private static void setACL(CreateBucketRequest.Builder b, Object acl) throws S3Exception {
		checkDirectoryBucketACL(b.build().bucket(), acl);
		if (acl instanceof String) b.acl((String) acl);
		b.overrideConfiguration(ovrACL(acl));
	}

	private static void setACL(CopyObjectRequest.Builder b, Object acl) throws S3Exception {
		checkDirectoryBucketACL(b.build().bucket(), acl);
		if (acl instanceof String) b.acl((String) acl);
		b.overrideConfiguration(ovrACL(acl));
	}

	private static void setACL(CreateMultipartUploadRequest.Builder b, Object acl) throws S3Exception {
		checkDirectoryBucketACL(b.build().bucket(), acl);
		if (acl instanceof String) b.acl((String) acl);
		b.overrideConfiguration(ovrACL(acl));
	}

	private static HostData toHostData(String host) throws S3Exception {
		int index = host.indexOf('.');
		String prefix;
		if (index != 2 || !host.substring(0, 2).equalsIgnoreCase("s3")) {
			throw new S3Exception("host name [" + host + "] is invalid, must start with [s3.]");
		}

		index = host.indexOf('.', 3);
		if (index == -1) {
			throw new S3Exception("host name [" + host + "] is invalid");
		}
		int index2 = host.indexOf('.', index + 1);

		// no region
		if (index2 == -1) {
			return new HostData(null, host.substring(3));
		}
		return new HostData(host.substring(3, index), host.substring(index + 1));
	}

	class ValidUntilMap<I> extends ConcurrentHashMap<String, I> {
		private static final long serialVersionUID = 238079099294942075L;
		private final long cachedAt;

		public ValidUntilMap(long cachedAt) {
			this.cachedAt = cachedAt;
		}
	}

	class ValidUntilList extends ArrayList<S3Info> {

		private static final long serialVersionUID = -1928364430347198544L;
		private final long cachedAt;

		public ValidUntilList(long cachedAt) {
			this.cachedAt = cachedAt;
		}
	}

	class ValidUntilElement<E> {
		private final long cachedAt;
		private final E element;
		// private Boolean isDirectory;

		public ValidUntilElement(E element, long cachedAt) {
			this.element = element;
			this.cachedAt = cachedAt;
			// this.isDirectory=isDirectory;
		}
	}

	class EL {

		private final boolean match;
		private final boolean isDirectory;
		private final boolean isObject;

		public EL(boolean match, boolean isDirectory, boolean isObject) {
			this.match = match;
			this.isDirectory = isDirectory;
			this.isObject = isObject;
		}
	}

	class ObjectFilter {

		private final String objectNameWithoutSlash;
		private final String objectNameWithSlash;
		private boolean recursive;

		public ObjectFilter(String objectName, boolean recursive) throws S3Exception {
			this.objectNameWithoutSlash = improveObjectName(objectName, false);
			this.objectNameWithSlash = improveObjectName(objectName, true);
			this.recursive = recursive;
		}

		public boolean accept(String objectName) {

			if (!objectNameWithoutSlash.equals(objectName) && !objectName.startsWith(objectNameWithSlash)) return false;

			if (!recursive && objectName.length() > objectNameWithSlash.length()) {
				String sub = objectName.substring(objectNameWithSlash.length());
				int index = sub.indexOf('/');
				if (index != -1 && index + 1 < sub.length()) return false;
			}
			return true;
		}
	}

	public static class S3BucketExists {
		private final String name;
		private final long cachedAt;
		private final boolean exists;

		public S3BucketExists(String name, long cachedAt, boolean exists) {
			this.name = name;
			this.cachedAt = cachedAt;
			this.exists = exists;
		}
	}

	private static class HostData {
		private String region;
		private String domain;

		private HostData(String region, String domain) {
			this.region = region;
			this.domain = domain;

		}

		@Override
		public String toString() {
			return "region:" + region + ";domain:" + domain + ";";
		}
	}

	private class CacheRegions extends Thread {

		private Log log;

		public CacheRegions(Log log) {
			this.log = log;
		}

		@Override
		public void run() {
			AmazonS3Client client = null;
			try {
				client = getAmazonS3(null, null);
				Region r;
				for (Bucket b: client.listBuckets().buckets()) {
					try {
						r = RegionFactory.getInstance(getBucketLocation(client, b.name()));
						if (log != null) log.trace("s3", "cache region [" + r.toString() + "] for bucket [" + b.name() + "]");
						cache.bucketRegions.put(b.name(), r);
						// we don't want this to make to much load
						sleep(100);
					}
					catch (Exception e) {
						// in case the bucket is gone in meantime, we don't care and don't log
						if (!(e instanceof AwsServiceException
								&& ("NoSuchBucket".equals(errorCode((AwsServiceException) e)) || "AccessDenied".equals(errorCode((AwsServiceException) e))))) {
							if (log != null) log.error("s3", e);
						}
					}
				}
			}
			catch (S3Exception e1) {
				if (!"AccessDenied".equalsIgnoreCase(e1.getErrorCode())) { // in case we can not the region because of access right, we don't care.
					if (log != null) log.log(Log.LEVEL_DEBUG, "s3", e1);
				}
			}
			catch (Exception e) {
				if (!(e.getCause() instanceof UnknownHostException)) {
					if (log != null) log.log(Log.LEVEL_DEBUG, "s3", e);
				}
			}

			finally {
				try {
					if (client != null) client.release();
				}
				catch (S3Exception e) {
					if (log != null) log.log(Log.LEVEL_DEBUG, "s3", e);
				}
			}
		}
	}

	public void shutdown() throws S3Exception {
		AmazonS3Client client = null;
		try {
			client = getAmazonS3(null, null);
			client.shutdown();
		}

		finally {
			if (client != null) client.release();
		}
	}

	public long getLiveTimeout() {
		return liveTimeout;
	}

}