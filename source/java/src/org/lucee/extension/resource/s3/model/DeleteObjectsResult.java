package org.lucee.extension.resource.s3.model;

import java.util.ArrayList;
import java.util.List;

/**
 * result of a multi object delete
 */
public class DeleteObjectsResult {

	private final List<DeletedObject> deletedObjects;

	public DeleteObjectsResult(List<DeletedObject> deletedObjects) {
		this.deletedObjects = deletedObjects == null ? new ArrayList<DeletedObject>() : deletedObjects;
	}

	public List<DeletedObject> getDeletedObjects() {
		return deletedObjects;
	}

	public static class DeletedObject {
		private String key;
		private String versionId;
		private boolean deleteMarker;
		private String deleteMarkerVersionId;

		public DeletedObject(String key, String versionId, boolean deleteMarker, String deleteMarkerVersionId) {
			this.key = key;
			this.versionId = versionId;
			this.deleteMarker = deleteMarker;
			this.deleteMarkerVersionId = deleteMarkerVersionId;
		}

		public String getKey() {
			return key;
		}

		public String getVersionId() {
			return versionId;
		}

		public boolean isDeleteMarker() {
			return deleteMarker;
		}

		public String getDeleteMarkerVersionId() {
			return deleteMarkerVersionId;
		}
	}
}
