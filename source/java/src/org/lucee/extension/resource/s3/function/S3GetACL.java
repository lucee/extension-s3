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

import lucee.loader.engine.CFMLEngine;
import lucee.loader.engine.CFMLEngineFactory;
import lucee.runtime.PageContext;
import lucee.runtime.exp.PageException;
import lucee.runtime.util.Cast;

public class S3GetACL extends S3Function {

	private static final long serialVersionUID = 444601125918704206L;

	@Override
	protected int argumentCount() {
		return 6;
	}

	@Override
	protected Object doInvoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length > 6 || args.length < 1) throw eng.getExceptionUtil().createFunctionException(pc, "S3GetACL", 1, 6, args.length);

		// required
		String bucketName = cast.toString(args[0]);

		// optional
		String objectName = args.length > 1 && !isEmpty(args[1]) ? cast.toString(args[1]) : null;
		String accessKeyId = args.length > 2 && args[2] != null ? cast.toString(args[2]) : null;
		String secretAccessKey = args.length > 3 && args[3] != null ? cast.toString(args[3]) : null;
		String host = args.length > 4 && args[4] != null ? cast.toString(args[4]) : null;
		double timeout = args.length > 5 && !isEmpty(args[5]) ? cast.toDoubleValue(args[5]) : 0;

		PropsAndEndpoint pae = extractFromPath(eng, bucketName, objectName, accessKeyId, secretAccessKey, host);

		try {
			// create S3 Instance
			S3 s3 = getS3(pae.props != null ? pae.props : toS3Properties(pc, accessKeyId, secretAccessKey, host), timeout, pc.getConfig());
			S3.checkDirectoryBucketACL(pae.bucketName, ""); // LDEV-7166
			return s3.getAccessControlList(pae.bucketName, pae.objectName);
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
	}
}