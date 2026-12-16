package org.lucee.extension.resource.s3.model;

import java.io.Closeable;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;

import software.amazon.awssdk.http.Abortable;

/**
 * an object with its content stream, the content must be closed to release the HTTP connection
 */
public class S3Object implements Closeable {

	private String key;
	private String bucketName;
	private ObjectMetadata metadata = new ObjectMetadata();
	private ContentStream content;

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public String getBucketName() {
		return bucketName;
	}

	public void setBucketName(String bucketName) {
		this.bucketName = bucketName;
	}

	public ObjectMetadata getObjectMetadata() {
		return metadata;
	}

	public void setObjectMetadata(ObjectMetadata metadata) {
		this.metadata = metadata;
	}

	public InputStream getObjectContent() {
		return content;
	}

	/**
	 * @param in the content stream of the response, if it is {@link Abortable} the connection is aborted
	 *            instead of read to the end when the stream is closed before all data was read
	 */
	public void setObjectContent(InputStream in) {
		this.content = in == null ? null : new ContentStream(in);
	}

	@Override
	public void close() throws IOException {
		if (content != null) content.close();
	}

	private static final class ContentStream extends FilterInputStream {
		private boolean eof;
		private boolean closed;

		ContentStream(InputStream in) {
			super(in);
		}

		@Override
		public int read() throws IOException {
			int b = super.read();
			if (b == -1) eof = true;
			return b;
		}

		@Override
		public int read(byte[] b, int off, int len) throws IOException {
			int n = super.read(b, off, len);
			if (n == -1) eof = true;
			return n;
		}

		@Override
		public void close() throws IOException {
			if (closed) return;
			closed = true;
			// not read to the end: drop the connection rather than reading the rest of a possibly large body
			if (!eof && in instanceof Abortable) {
				try {
					((Abortable) in).abort();
				}
				catch (Exception ignore) {
				}
			}
			super.close();
		}
	}
}
