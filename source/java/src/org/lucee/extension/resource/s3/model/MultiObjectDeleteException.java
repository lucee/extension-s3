package org.lucee.extension.resource.s3.model;

import java.util.ArrayList;
import java.util.List;

/**
 * thrown by a multi object delete when at least one of the keys could not be deleted
 */
public class MultiObjectDeleteException extends AmazonS3Exception {

	private static final long serialVersionUID = 1L;

	private final List<DeleteError> errors = new ArrayList<DeleteError>();
	private final List<DeleteObjectsResult.DeletedObject> deletedObjects = new ArrayList<DeleteObjectsResult.DeletedObject>();

	public MultiObjectDeleteException(List<DeleteError> errors, List<DeleteObjectsResult.DeletedObject> deletedObjects) {
		super("One or more objects could not be deleted");
		if (errors != null) this.errors.addAll(errors);
		if (deletedObjects != null) this.deletedObjects.addAll(deletedObjects);
	}

	public List<DeleteError> getErrors() {
		return errors;
	}

	public List<DeleteObjectsResult.DeletedObject> getDeletedObjects() {
		return deletedObjects;
	}

	@Override
	public String getErrorCode() {
		return super.getErrorCode();
	}

	public static class DeleteError {
		private String key;
		private String versionId;
		private String code;
		private String message;

		public DeleteError(String key, String versionId, String code, String message) {
			this.key = key;
			this.versionId = versionId;
			this.code = code;
			this.message = message;
		}

		public String getKey() {
			return key;
		}

		public String getVersionId() {
			return versionId;
		}

		public String getCode() {
			return code;
		}

		public String getMessage() {
			return message;
		}
	}
}
