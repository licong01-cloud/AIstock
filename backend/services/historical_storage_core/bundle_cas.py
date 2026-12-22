"""Immutable, indexed, concatenated Zstandard frames of canonical NDJSON.

A Zstandard skippable frame closes the indexed NDJSON data stream. The
single content-addressed file is published atomically after one fsync.
Each record retains its own SHA and bounded frame location.
"""
from __future__ import annotations

import hashlib
import os
import tempfile
import struct
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Mapping

import orjson

from .fast_canonical import canonical_json_bytes, canonical_sequence_sha256


_BLOCK_BYTES = 1024 * 1024
_REPARSE_POINT = 0x400
_INDEX_MAGIC = 0x184D2A50
_INDEX_LENGTH = struct.Struct("<Q")
_FRAME_HEADER = struct.Struct("<II")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _digest_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(_BLOCK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def _check_namespace(root: Path, directory: Path) -> None:
    if not directory.is_relative_to(root) or directory.resolve() != directory:
        raise ValueError("bundle namespace escapes its registered root")
    for path in (directory, *directory.parents):
        stat = path.lstat()
        if path.is_symlink() or getattr(stat, "st_file_attributes", 0) & _REPARSE_POINT:
            raise ValueError("bundle namespace contains a reparse point")
        if path == root:
            break


def _stamp(path: Path) -> tuple[int, ...]:
    stat = path.lstat()
    if path.is_symlink() or getattr(stat, "st_file_attributes", 0) & _REPARSE_POINT:
        raise ValueError("bundle artifact contains a reparse point")
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _publish_no_replace(source: Path, target: Path, expected_sha: str) -> None:
    try:
        os.link(source, target)
    except FileExistsError:
        _stamp(target)
        if _digest_file(target) != expected_sha:
            raise ValueError("bundle content-addressed collision")


@dataclass(frozen=True)
class BundleRecord:
    identity: str
    logical_id: str
    content_hash: str
    raw: bytes
    ref_metadata: Mapping[str, str] | None = None


@dataclass(frozen=True)
class PublishedBundle:
    manifest_path: Path
    manifest_sha256: str
    bundle_path: Path
    bundle_sha256: str
    record_count: int
    ordered_record_sha256: str


class BundleCAS:
    def __init__(self, root: Path) -> None:
        self.root = root.resolve(strict=True)
        self.data_dir = self.root / "outcome-bundles"
        self._zstd_codec = None

    @property
    def _codec(self):
        if self._zstd_codec is None:
            import pyarrow as pa
            self._zstd_codec = pa.Codec("zstd", compression_level=3)
        return self._zstd_codec

    def publish(self, records: Iterable[BundleRecord]) -> PublishedBundle:
        self.data_dir.mkdir(exist_ok=True)
        _check_namespace(self.root, self.data_dir)
        data_temp = None
        index: list[dict] = []
        data_digest = hashlib.sha256()
        frame_rows: list[BundleRecord] = []
        frame_size = 0
        last_key = None
        identities = set()
        try:
            with tempfile.NamedTemporaryFile(dir=self.data_dir, prefix=".bundle-", delete=False) as stream:
                data_temp = Path(stream.name)

                def flush_frame() -> None:
                    nonlocal frame_size
                    if not frame_rows:
                        return
                    raw = b"".join(record.raw for record in frame_rows)
                    compressed = bytes(self._codec.compress(raw))
                    offset = stream.tell()
                    stream.write(compressed)
                    data_digest.update(compressed)
                    frame_sha = _sha(compressed)
                    raw_offset = 0
                    for record in frame_rows:
                        index.append({
                            "identity": record.identity,
                            "outcome_logical_id": record.logical_id,
                            "outcome_content_hash": record.content_hash,
                            "frame_offset": offset,
                            "frame_size": len(compressed),
                            "frame_raw_size": len(raw),
                            "frame_sha256": frame_sha,
                            "raw_offset": raw_offset,
                            "raw_size": len(record.raw),
                            "record_sha256": _sha(record.raw),
                            **({"ref_metadata": dict(record.ref_metadata)} if record.ref_metadata is not None else {}),
                        })
                        raw_offset += len(record.raw)
                    frame_rows.clear()
                    frame_size = 0

                for record in records:
                    key = (record.logical_id, record.content_hash, record.identity)
                    if (last_key is not None and key <= last_key) or record.identity in identities:
                        raise ValueError("bundle records must be sorted with distinct identities")
                    if not record.raw.endswith(b"\n") or b"\n" in record.raw[:-1]:
                        raise ValueError("bundle record must be one canonical NDJSON line")
                    if frame_rows and frame_size + len(record.raw) > _BLOCK_BYTES:
                        flush_frame()
                    frame_rows.append(record)
                    identities.add(record.identity)
                    frame_size += len(record.raw)
                    last_key = key
                flush_frame()
                if not index:
                    raise ValueError("cannot publish an empty bundle")
                data_hash = data_digest.hexdigest()
                ordered_hash = canonical_sequence_sha256(
                    (entry["outcome_logical_id"], entry["outcome_content_hash"]) for entry in index
                )
                manifest = {
                    "bundle_format_version": 2,
                    "bundle_file_sha256": data_hash,
                    "bundle_data_bytes": stream.tell(),
                    "record_count": len(index),
                    "merkle_or_stream_sha256": ordered_hash,
                    "records": index,
                }
                raw_manifest = canonical_json_bytes(manifest)
                trailer = (
                    _FRAME_HEADER.pack(_INDEX_MAGIC, len(raw_manifest) + _INDEX_LENGTH.size)
                    + raw_manifest + _INDEX_LENGTH.pack(len(raw_manifest))
                )
                stream.write(trailer)
                data_digest.update(trailer)
                stream.flush()
                os.fsync(stream.fileno())
            file_hash = data_digest.hexdigest()
            bundle_path = self.data_dir / f"{file_hash}.jsonl.zst"
            _publish_no_replace(data_temp, bundle_path, file_hash)
            # The whole immutable file is content addressed; the embedded
            # manifest also independently closes the compressed data region.
            return PublishedBundle(bundle_path, file_hash, bundle_path, data_hash, len(index), ordered_hash)
        finally:
            if data_temp is not None:
                data_temp.unlink(missing_ok=True)

    def open(self, manifest_sha256: str) -> "BundleReader":
        return BundleReader(self, manifest_sha256)


class BundleReader:
    def __init__(self, cas: BundleCAS, manifest_sha256: str) -> None:
        if len(manifest_sha256) != 64 or any(c not in "0123456789abcdef" for c in manifest_sha256):
            raise ValueError("invalid bundle manifest identity")
        self._cas = cas
        _check_namespace(cas.root, cas.data_dir)
        self.bundle_path = cas.data_dir / f"{manifest_sha256}.jsonl.zst"
        self.manifest_path = self.bundle_path
        self.bundle_stamp = _stamp(self.bundle_path)
        self.manifest_stamp = self.bundle_stamp
        size = self.bundle_stamp[2]
        with self.bundle_path.open("rb") as stream:
            if size < _INDEX_LENGTH.size + _FRAME_HEADER.size:
                raise ValueError("bundle index trailer is truncated")
            stream.seek(-_INDEX_LENGTH.size, os.SEEK_END)
            length = _INDEX_LENGTH.unpack(stream.read(_INDEX_LENGTH.size))[0]
            offset = size - _INDEX_LENGTH.size - length - _FRAME_HEADER.size
            if offset <= 0:
                raise ValueError("bundle index length exceeds the file")
            stream.seek(offset)
            magic, frame_size = _FRAME_HEADER.unpack(stream.read(_FRAME_HEADER.size))
            if magic != _INDEX_MAGIC or frame_size != length + _INDEX_LENGTH.size:
                raise ValueError("bundle index is not a valid Zstandard skippable frame")
            raw = stream.read(length)
            manifest = orjson.loads(raw)
            if (manifest["bundle_format_version"] != 2 or manifest["bundle_data_bytes"] != offset
                    or canonical_json_bytes(manifest) != raw):
                raise ValueError("invalid canonical bundle manifest")
            stream.seek(0)
            digest = hashlib.sha256()
            remaining = offset
            while remaining:
                block = stream.read(min(_BLOCK_BYTES, remaining))
                if not block:
                    raise ValueError("bundle data is truncated")
                digest.update(block)
                remaining -= len(block)
            if digest.hexdigest() != manifest["bundle_file_sha256"]:
                raise ValueError("bundle compressed data SHA mismatch")
            digest.update(stream.read())
            if digest.hexdigest() != manifest_sha256 or _stamp(self.bundle_path) != self.bundle_stamp:
                raise ValueError("bundle file SHA mismatch")
        records = manifest["records"]
        ordered_hash = canonical_sequence_sha256(
            (entry["outcome_logical_id"], entry["outcome_content_hash"]) for entry in records
        )
        if not records or len(records) != manifest["record_count"] or ordered_hash != manifest["merkle_or_stream_sha256"]:
            raise ValueError("bundle index count or ordered identity differs")
        self.entries = {entry["identity"]: entry for entry in records}
        if len(self.entries) != len(records):
            raise ValueError("bundle index contains duplicate records")
        self.ordered_record_sha256 = ordered_hash
        self._frame_key = None
        self._frame = b""

    def verify_stamp(self) -> None:
        if _stamp(self.bundle_path) != self.bundle_stamp:
            raise ValueError("immutable bundle changed after verification")

    def read(self, identity: str) -> bytes:
        self.verify_stamp()
        entry = self.entries[identity]
        frame_key = (entry["frame_offset"], entry["frame_size"], entry["frame_sha256"])
        if frame_key != self._frame_key:
            with self.bundle_path.open("rb") as stream:
                stream.seek(entry["frame_offset"])
                compressed = stream.read(entry["frame_size"])
            if len(compressed) != entry["frame_size"] or _sha(compressed) != entry["frame_sha256"]:
                raise ValueError("bundle frame SHA mismatch")
            self._frame = bytes(self._cas._codec.decompress(compressed, entry["frame_raw_size"]))
            self._frame_key = frame_key
        raw = self._frame[entry["raw_offset"]:entry["raw_offset"] + entry["raw_size"]]
        if len(raw) != entry["raw_size"] or _sha(raw) != entry["record_sha256"]:
            raise ValueError("bundle record SHA mismatch")
        self.verify_stamp()
        return raw

    def iter_records(self):
        """Read each immutable frame once in manifest order."""
        self.verify_stamp()
        frame_key = None
        frame = b""
        with self.bundle_path.open("rb") as stream:
            for identity, entry in self.entries.items():
                key = (entry["frame_offset"], entry["frame_size"], entry["frame_sha256"])
                if key != frame_key:
                    stream.seek(entry["frame_offset"])
                    compressed = stream.read(entry["frame_size"])
                    if len(compressed) != entry["frame_size"] or _sha(compressed) != entry["frame_sha256"]:
                        raise ValueError("bundle frame SHA mismatch")
                    frame = bytes(self._cas._codec.decompress(compressed, entry["frame_raw_size"]))
                    frame_key = key
                raw = frame[entry["raw_offset"]:entry["raw_offset"] + entry["raw_size"]]
                if len(raw) != entry["raw_size"] or _sha(raw) != entry["record_sha256"]:
                    raise ValueError("bundle record SHA mismatch")
                yield identity, raw
        self.verify_stamp()
