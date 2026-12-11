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
import lucee.runtime.type.Struct;
import lucee.runtime.util.Cast;

public class S3SetMetaData extends S3Function {

	private static final long serialVersionUID = 6627533385114703836L;

	@Override
	protected int argumentCount() {
		return 8;
	}

	@Override
	protected Object doInvoke(PageContext pc, Object[] args) throws PageException {
		CFMLEngine eng = CFMLEngineFactory.getInstance();
		Cast cast = eng.getCastUtil();
		if (args.length > 8 || args.length < 3) throw eng.getExceptionUtil().createFunctionException(pc, "S3SetMetaData", 3, 8, args.length);

		// required
		String bucketName = cast.toString(args[0]);
		String objectName = cast.toString(args[1]);
		Struct metadata = cast.toStruct(args[2]);
		if (isEmpty(objectName)) objectName = null;

		// optional
		String accessKeyId = args.length > 3 && args[3] != null ? cast.toString(args[3]) : null;
		String secretAccessKey = args.length > 4 && args[4] != null ? cast.toString(args[4]) : null;
		String host = args.length > 5 && args[5] != null ? cast.toString(args[5]) : null;
		double timeout = args.length > 6 && !isEmpty(args[6]) ? cast.toDoubleValue(args[6]) : 0;
		boolean merge = args.length > 7 && !isEmpty(args[7]) ? cast.toBooleanValue(args[7]) : false;

		PropsAndEndpoint pae = extractFromPath(eng, bucketName, objectName, accessKeyId, secretAccessKey, host);

		try {
			// create S3 Instance
			S3 s3 = getS3(pae.props != null ? pae.props : toS3Properties(pc, accessKeyId, secretAccessKey, host), timeout, pc.getConfig());
			s3.setMetaData(pae.bucketName, pae.objectName, metadata, merge);
			return null;
		}
		catch (Exception e) {
			throw S3Util.toPageException(e);
		}
	}
}