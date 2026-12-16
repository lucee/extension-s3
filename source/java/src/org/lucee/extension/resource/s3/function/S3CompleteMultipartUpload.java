package org.lucee.extension.resource.s3.function;

import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.S3Util;


import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.loader.util.Util;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.type.Array;
import lucee.runtime.type.Struct;
import lucee.runtime.util.Cast;

/**
 * LDEV-7143: completes a multipart upload
 * 
 * s3CompleteMultipartUpload( bucketNameOrPath, objectName, uploadId, parts, accessKeyId,
 * secretAccessKey, host, timeout )
 */
public class S3CompleteMultipartUpload extends S3Function {

	private static final long serialVersionUID = -2486019513284718843L;

	@Override
	public Object invoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length < 4 || args.length > 8) throw eng.getExceptionUtil().createFunctionException(pc, "S3CompleteMultipartUpload", 4, 8, args.length);

		String bucketNameOrPath = cast.toString(args[0]);
		String objectName = !isEmpty(args[1]) ? cast.toString(args[1]) : null;
		String uploadId = !isEmpty(args[2]) ? cast.toString(args[2]).trim() : null;
		String accessKeyId = args.length > 4 && args[4] != null ? cast.toString(args[4]) : null;
		String secretAccessKey = args.length > 5 && args[5] != null ? cast.toString(args[5]) : null;
		String host = args.length > 6 && args[6] != null ? cast.toString(args[6]) : null;
		double timeout = args.length > 7 && !isEmpty(args[7]) ? cast.toDoubleValue(args[7]) : 0;

		if (uploadId == null) throw eng.getExceptionUtil().createFunctionException(pc, "S3CompleteMultipartUpload", 3, "uploadId", "the upload id is required", null);
		// validated before any request
		List<CompletedPart> parts = toParts(pc, eng, args[3]);

		try {
			PropsAndEndpoint pae = extractFromPath(eng, bucketNameOrPath, objectName, accessKeyId, secretAccessKey, host);
			S3 s3 = S3.getInstance(pae.props != null ? pae.props : toS3Properties(pc, accessKeyId, secretAccessKey, host), toTimeout(timeout), pc.getConfig());
			CompleteMultipartUploadResponse res = s3.completeMultipartUpload(pae.bucketName, pae.objectName, uploadId, parts);
			Struct sct = eng.getCreationUtil().createStruct();
			sct.set("bucketName", pae.bucketName);
			sct.set("objectName", res.key() == null ? pae.objectName : res.key());
			sct.set("eTag", S3.removeQuotes(res.eTag()));
			sct.set("versionId", res.versionId() == null ? "" : res.versionId());
			sct.set("location", res.location() == null ? "" : res.location());
			return sct;
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
	}

	/**
	 * the parts as array of structs {partNumber, eTag}: not empty, part numbers 1 - 10000 and unique,
	 * eTag not empty (surrounding quotes are removed), sorted by the part number
	 */
	static List<CompletedPart> toParts(PageContext pc, CFMLEngine eng, Object value) throws PageException {
		Cast cast = eng.getCastUtil();
		Array arr = cast.toArray(value, null);
		if (arr == null) throw eng.getExceptionUtil().createFunctionException(pc, "S3CompleteMultipartUpload", 4, "parts", "parts must be an array of structs with the keys partNumber and eTag", null);
		if (arr.size() == 0) throw eng.getExceptionUtil().createFunctionException(pc, "S3CompleteMultipartUpload", 4, "parts", "parts can not be empty", null);
		if (arr.size() > 10000) throw eng.getExceptionUtil().createFunctionException(pc, "S3CompleteMultipartUpload", 4, "parts", "a multipart upload has at most 10000 parts", null);
		List<CompletedPart> list = new ArrayList<CompletedPart>(arr.size());
		Set<Integer> numbers = new HashSet<Integer>();
		for (int i = 1; i <= arr.size(); i++) {
			Struct sct = cast.toStruct(arr.get(i, null), null);
			if (sct == null) throw eng.getExceptionUtil().createFunctionException(pc, "S3CompleteMultipartUpload", 4, "parts", "the entry [" + i + "] is not a struct", null);
			Object nr = sct.get("partNumber", null);
			if (nr == null) nr = sct.get("number", null);
			int number = nr == null ? 0 : cast.toIntValue(nr, 0);
			if (number < 1 || number > 10000)
				throw eng.getExceptionUtil().createFunctionException(pc, "S3CompleteMultipartUpload", 4, "parts", "the entry [" + i + "] has no valid partNumber (1 - 10000)", null);
			if (!numbers.add(number)) throw eng.getExceptionUtil().createFunctionException(pc, "S3CompleteMultipartUpload", 4, "parts", "the partNumber [" + number + "] is defined twice", null);
			// struct keys are case insensitive: eTag, etag and ETag
			String etag = cast.toString(sct.get("eTag", null), null);
			if (etag != null) etag = etag.trim();
			if (etag != null && etag.length() > 1 && etag.startsWith("\"") && etag.endsWith("\"")) etag = etag.substring(1, etag.length() - 1).trim();
			if (Util.isEmpty(etag, true)) throw eng.getExceptionUtil().createFunctionException(pc, "S3CompleteMultipartUpload", 4, "parts", "the entry [" + i + "] has no eTag", null);
			list.add(CompletedPart.builder().partNumber(number).eTag(etag).build());
		}
		Collections.sort(list, new Comparator<CompletedPart>() {
			@Override
			public int compare(CompletedPart a, CompletedPart b) {
				return Integer.compare(a.partNumber(), b.partNumber());
			}
		});
		return list;
	}
}
