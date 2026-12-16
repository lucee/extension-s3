package org.lucee.extension.resource.s3.util;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;

import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

/**
 * Input stream that releases the parent {@link ResponseInputStream} (and its HTTP connection) when closed.
 */
public final class S3ObjectInputStream extends FilterInputStream {

	private final ResponseInputStream<GetObjectResponse> s3Object;
	private boolean closed;

	public S3ObjectInputStream(ResponseInputStream<GetObjectResponse> s3Object) {
		super(s3Object);
		this.s3Object = s3Object;
	}

	@Override
	public void close() throws IOException {
		if (closed) return;
		closed = true;
		try {
			super.close();
		}
		finally {
			try {
				s3Object.close();
			}
			catch (IOException e) {
				throw e;
			}
			catch (Exception e) {
				throw new IOException("failed to close S3Object", e);
			}
		}
	}
}
