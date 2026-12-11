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
package org.lucee.extension.resource.s3.function;

import org.lucee.extension.resource.s3.S3Util;
import org.lucee.extension.resource.s3.S3;
import org.lucee.extension.resource.s3.S3Properties;

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.util.Cast;

public class S3GetMetaData extends S3Function {

	private static final long serialVersionUID = -8327655852209393793L;

	@Override
	protected int argumentCount() {
		return 7;
	}

	@Override
	protected Object doInvoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length > 7 || args.length < 1) throw eng.getExceptionUtil().createFunctionException(pc, "S3GetMetaData", 1, 7, args.length);

		// required
		String bucketName = cast.toString(args[0]);

		// optional
		String objectName = args.length > 1 && !isEmpty(args[1]) ? cast.toString(args[1]) : null;
		String accessKeyId = args.length > 2 && args[2] != null ? cast.toString(args[2]) : null;
		String secretAccessKey = args.length > 3 && args[3] != null ? cast.toString(args[3]) : null;
		String host = args.length > 4 && args[4] != null ? cast.toString(args[4]) : null;
		double timeout = args.length > 5 && !isEmpty(args[5]) ? cast.toDoubleValue(args[5]) : 0;
		boolean acl = args.length > 6 && !isEmpty(args[6]) ? cast.toBooleanValue(args[6]) : true;

		PropsAndEndpoint pae = extractFromPath(eng, bucketName, objectName, accessKeyId, secretAccessKey, host);
		/*
		 * print.e("--------------"); print.e("accessKeyId:" + accessKeyId); print.e("secretAccessKey:" +
		 * secretAccessKey); print.e("host:" + host); print.e("timeout:" + timeout);
		 * 
		 * if (pae.props != null) print.e(pae.props); else print.e(toS3Properties(pc, accessKeyId,
		 * secretAccessKey, host)); print.e("pae.bucketName:" + pae.bucketName); print.e("pae.objectName:" +
		 * pae.objectName);
		 */

		S3Properties props = pae.props != null ? pae.props : toS3Properties(pc, accessKeyId, secretAccessKey, host);
		try {
			// create S3 Instance
			S3 s3 = getS3(props, timeout, pc.getConfig());
			if (!acl) return s3.getMetaDataLean(pae.bucketName, pae.objectName);
			return s3.getMetaData(pae.bucketName, pae.objectName);
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
	}
}