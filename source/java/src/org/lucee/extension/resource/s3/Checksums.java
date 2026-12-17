package org.lucee.extension.resource.s3;

import lucee.runtime.type.Struct;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/**
 * LDEV-7165: the checksum argument of S3GetMetaData and StoreGetMetaData, and the checksumAlgorithm
 * argument of S3Write and S3Upload, valid for the current call only.
 */
public final class Checksums {

	private static final ThreadLocal<Boolean> READ = new ThreadLocal<Boolean>();
	private static final ThreadLocal<ChecksumAlgorithm> WRITE = new ThreadLocal<ChecksumAlgorithm>();

	private Checksums() {}

	public static boolean readEnabled() {
		return Boolean.TRUE.equals(READ.get());
	}

	public static Boolean setRead(boolean enabled) {
		Boolean prev = READ.get();
		if (enabled) READ.set(Boolean.TRUE);
		else READ.remove();
		return prev;
	}

	public static void restoreRead(Boolean prev) {
		if (prev == null) READ.remove();
		else READ.set(prev);
	}

	public static ChecksumAlgorithm writeAlgorithm() {
		return WRITE.get();
	}

	public static ChecksumAlgorithm setWrite(ChecksumAlgorithm a) {
		ChecksumAlgorithm prev = WRITE.get();
		if (a == null) WRITE.remove();
		else WRITE.set(a);
		return prev;
	}

	public static void restoreWrite(ChecksumAlgorithm prev) {
		if (prev == null) WRITE.remove();
		else WRITE.set(prev);
	}

	/** parses checksumAlgorithm (case insensitive, CRC32C or CRC32-C, CRC64NVME or CRC64-NVME) */
	public static ChecksumAlgorithm parseAlgorithm(Object value) throws S3Exception {
		if (value == null) return null;
		String s = value.toString().trim();
		if (s.isEmpty()) return null;
		String n = s.toUpperCase().replace("-", "").replace("_", "");
		if (n.equals("CRC32")) return ChecksumAlgorithm.CRC32;
		if (n.equals("CRC32C")) return ChecksumAlgorithm.CRC32_C;
		if (n.equals("CRC64NVME")) return ChecksumAlgorithm.CRC64_NVME;
		if (n.equals("SHA1")) return ChecksumAlgorithm.SHA1;
		if (n.equals("SHA256")) return ChecksumAlgorithm.SHA256;
		throw new S3Exception("invalid value [" + s + "] for the argument [checksumAlgorithm], valid values are [CRC32, CRC32C, CRC64NVME, SHA1, SHA256]");
	}

	public static void apply(PutObjectRequest.Builder b) {
		ChecksumAlgorithm a = WRITE.get();
		if (a != null) b.checksumAlgorithm(a);
	}

	public static void apply(CreateMultipartUploadRequest.Builder b) {
		ChecksumAlgorithm a = WRITE.get();
		if (a != null) b.checksumAlgorithm(a);
	}

	/** adds checksumAlgorithm, checksum and checksumType when the HEAD response has a checksum */
	public static void addTo(Struct data, HeadObjectResponse md) {
		if (md == null) return;
		String alg = null;
		String value = null;
		if (md.checksumCRC32() != null) {
			alg = "CRC32";
			value = md.checksumCRC32();
		}
		else if (md.checksumCRC32C() != null) {
			alg = "CRC32C";
			value = md.checksumCRC32C();
		}
		else if (md.checksumCRC64NVME() != null) {
			alg = "CRC64NVME";
			value = md.checksumCRC64NVME();
		}
		else if (md.checksumSHA1() != null) {
			alg = "SHA1";
			value = md.checksumSHA1();
		}
		else if (md.checksumSHA256() != null) {
			alg = "SHA256";
			value = md.checksumSHA256();
		}
		if (alg == null) return;
		data.setEL("checksumAlgorithm", alg);
		data.setEL("checksum", value);
		if (md.checksumType() != null) data.setEL("checksumType", md.checksumTypeAsString());
	}
}
