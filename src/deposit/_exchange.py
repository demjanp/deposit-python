"""Opaque Exchange intake, relay and leased reads."""

from base64 import b64decode, b64encode
from collections.abc import Mapping
from contextlib import contextmanager, suppress
from io import BufferedReader, BytesIO, FileIO, RawIOBase
import json
import os
from pathlib import Path
import re
from shutil import copyfileobj
from stat import S_ISREG
import tempfile
from threading import RLock
from weakref import WeakSet
from zipfile import ZipFile

from .errors import DepositError, OperationCommittedAfterCancel, OutcomeUnknown, TransportError
from .networkx import from_networkx


CHUNK_BYTES = 1024 * 1024
MAX_UPLOAD_BATCH_BYTES = 16 * CHUNK_BYTES
_RESOURCE = re.compile(r"resources/[a-f0-9]{64}")


def _invalid(message):
    return DepositError("INVALID_RESPONSE", message)


class ExchangeBundle:
    """An immutable package reference for leased ZIP and resource streams."""

    def __init__(self, endpoint, reference, *, namespace_id=None, on_close=None):
        self._endpoint = endpoint
        self._reference = dict(reference)
        self._closed = False
        self._namespace_id = namespace_id
        self._on_close = on_close
        self._lock = RLock()
        self._readers = WeakSet()
        if (not all(isinstance(reference.get(key), str) for key in ("packageId", "grant"))
                or type(reference.get("bytes")) is not int or reference["bytes"] < 0):
            raise _invalid("Invalid Exchange package reference")

    @property
    def source(self):
        return {name: self._reference[name] for name in ("packageId", "grant")}

    def _request(self, method, *arguments):
        with self._lock:
            if self._closed:
                raise ValueError("Exchange bundle is closed")
            return self._endpoint.call(f"deposit.exchange.{method}", *self.source.values(), *arguments)

    def _live_identity(self):
        with self._lock:
            if self._closed:
                raise ValueError("Exchange bundle is closed")
            return self._endpoint.live_identity()

    def _source_namespace(self):
        with self._lock:
            if self._closed:
                raise ValueError("Exchange bundle is closed")
            if self._namespace_id is not None:
                return self._namespace_id
        with _archive(self) as archive, archive.open("manifest.json") as manifest:
            return json.load(manifest).get("sourceNamespaceId")

    def open_resource(self, entry):
        """Read a known content-addressed resource member."""
        if not isinstance(entry, str) or not _RESOURCE.fullmatch(entry):
            raise ValueError("Invalid Exchange resource member")
        return self._reader(entry, None)

    def open_package_stream(self):
        return self._reader("package", self._reference["bytes"])

    def _reader(self, member, size):
        with self._lock:
            if self._closed:
                raise ValueError("Exchange bundle is closed")
            reader = _Reader(self, member, size)
            self._readers.add(reader)
            return reader

    def save(self, path):
        target = Path(path)
        temporary = None
        try:
            with self.open_package_stream() as source, tempfile.NamedTemporaryFile(
                mode="wb", dir=target.parent, prefix=".deposit-", suffix=".tmp", delete=False
            ) as output:
                temporary = Path(output.name)
                while block := source.read(CHUNK_BYTES):
                    output.write(block)
                output.flush()
                os.fsync(output.fileno())
            os.replace(temporary, target)
            temporary = None
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def close(self):
        with self._lock:
            if not self._closed:
                try:
                    discard_package(self._endpoint, self.source, control=True)
                finally:
                    self._detach()

    def _detach(self):
        with self._lock:
            if not self._closed:
                self._closed = True
                for reader in tuple(self._readers):
                    reader.close()
                try:
                    self._endpoint.close()
                finally:
                    if self._on_close is not None:
                        self._on_close(self)

    def __enter__(self):
        return self

    def __exit__(self, error_type, *_):
        if error_type is None:
            self.close()
        else:
            with suppress(Exception):
                self.close()


class _Reader(RawIOBase):
    def __init__(self, bundle, member, size):
        self._bundle, self._member, self._size = bundle, member, size
        self._offset = 0
        self._lease = None
        self._verified = False

    def readable(self):
        return True

    def readinto(self, target):
        if self.closed:
            raise ValueError("Exchange stream is closed")
        if self._verified or not target:
            return 0
        limit = min(len(target), CHUNK_BYTES)
        result = self._bundle._request("readChunk", self._lease, self._member, self._offset, limit)
        if self._lease is None:
            lease, size = result.get("leaseId"), result.get("bytes")
            if (not isinstance(lease, str) or not lease or type(size) is not int or size < 0
                    or self._size is not None and size != self._size):
                raise _invalid("Invalid Exchange read lease or member length")
            self._lease, self._size = lease, size
        encoded = result.get("bytesBase64")
        if not isinstance(encoded, str) or len(encoded) > 4 * ((limit + 2) // 3):
            raise _invalid("Invalid Exchange chunk")
        try:
            block = b64decode(encoded, validate=True)
        except ValueError as exc:
            raise _invalid("Invalid Exchange chunk encoding") from exc
        if (result.get("offset") != self._offset or result.get("length") != len(block)
                or len(block) != min(limit, self._size - self._offset)):
            raise _invalid("Invalid Exchange chunk position or length")
        self._offset += len(block)
        if self._offset == self._size:
            self._verified = True
        target[:len(block)] = block
        return len(block)


@contextmanager
def _provider(source):
    if isinstance(source, bytes):
        with BytesIO(source) as stream:
            yield stream
    elif isinstance(source, (str, os.PathLike)):
        with Path(source).open("rb") as stream:
            yield stream
    elif callable(getattr(source, "read", None)):
        yield source
    elif callable(source):
        with source() as stream:
            if not callable(getattr(stream, "read", None)):
                raise TypeError("Exchange provider must return a binary stream")
            yield stream
    else:
        raise TypeError("Exchange provider must be bytes, a path, or a binary stream")


def _stream_blocks(stream, size=CHUNK_BYTES):
    while True:
        block = stream.read(size)
        if not isinstance(block, bytes) or len(block) > size:
            raise TypeError("Exchange provider must return bounded bytes")
        if not block:
            return
        yield block


def _batches(blocks, size):
    buffer = bytearray()
    for block in blocks:
        if not buffer and len(block) == size:
            yield block
            continue
        remaining = size - len(buffer)
        if len(block) >= remaining:
            buffer.extend(block[:remaining])
            yield bytes(buffer)
            buffer.clear()
            block = block[remaining:]
        buffer.extend(block)
    if buffer:
        yield bytes(buffer)


def _upload(execution, upload, member, blocks, batch_size):
    if batch_size:
        blocks = _batches(blocks, batch_size)
    offset = 0
    for block in blocks:
        _chunk(execution, upload, member, offset, block, batch_size)
        offset += len(block)
    if offset == 0 and member.startswith("resources/"):
        _chunk(execution, upload, member, 0, b"", batch_size)


def _chunk(execution, upload, member, offset, block, batch_size):
    if batch_size:
        result = execution.upload_batch(upload, member, offset, block)
    else:
        result = execution.run("deposit.exchange.uploadChunk", upload, member, offset, b64encode(block).decode("ascii"))
    if (result.get("uploadId"), result.get("member"), result.get("nextOffset")) != (upload, member, offset + len(block)):
        raise _invalid("Exchange upload acknowledgement differs")


def _zip_metadata(endpoint, stream):
    if not getattr(endpoint, "supports_sized_exchange_zip", False):
        return {}
    if type(stream) is BytesIO:
        return {"bytes": max(0, stream.getbuffer().nbytes - stream.tell())}
    if type(stream) is not FileIO and not (type(stream) is BufferedReader and type(stream.raw) is FileIO):
        return {}
    try:
        info = os.fstat(stream.fileno())
        if S_ISREG(info.st_mode):
            return {"bytes": max(0, info.st_size - stream.tell())}
    except OSError:
        pass
    return {}


def _file_blocks(stream, size):
    buffer = bytearray(size)
    with memoryview(buffer) as view:
        while True:
            filled = 0
            while filled < size:
                count = stream.readinto(view[filled:])
                if not count:
                    if filled:
                        yield buffer[:filled]
                    return
                filled += count
            yield buffer


def _upload_zip(execution, upload, stream, batch_size, metadata):
    if batch_size:
        blocks = _file_blocks(stream, batch_size) if "bytes" in metadata else _batches(
            _stream_blocks(stream, batch_size), batch_size
        )
        execution.upload_zip_batches(upload, blocks)
    else:
        _upload(execution, upload, "package", _stream_blocks(stream), batch_size)


def stage_zip(endpoint, source):
    """Send original package bytes from the current stream position."""
    with _provider(source) as stream:
        metadata = _zip_metadata(endpoint, stream)
        with _intake(endpoint, "zip", metadata) as (execution, upload, batch_size):
            _upload_zip(execution, upload, stream, batch_size, metadata)
            return execution.run("deposit.exchange.finishUpload", upload)


def discard_package(endpoint, reference, *, control=False):
    """Release an owned package when its caller finishes with it."""
    if not isinstance(reference, dict):
        return
    package_id, grant = reference.get("packageId"), reference.get("grant")
    if isinstance(package_id, str) and isinstance(grant, str):
        request = endpoint.control if control else endpoint.call
        with suppress(DepositError, TransportError):
            request("deposit.exchange.discard", package_id, grant)


@contextmanager
def _intake(endpoint, kind, metadata):
    try:
        with endpoint.execution() as execution:
            reference = execution.run("deposit.exchange.beginUpload", endpoint.scope, kind, metadata)
            upload = reference.get("uploadId")
            if not isinstance(upload, str):
                raise _invalid("Exchange upload acknowledgement has no identity")
            try:
                batch_size = reference.get("bufferedBatchBytes", 0)
                if type(batch_size) is not int or (batch_size and batch_size < CHUNK_BYTES):
                    raise _invalid("Exchange upload acknowledgement has an invalid batch limit")
                yield execution, upload, min(batch_size, MAX_UPLOAD_BATCH_BYTES)
            except OutcomeUnknown:
                raise
            except OperationCommittedAfterCancel as exc:
                result = exc.details.get("result")
                discard_package(endpoint, result, control=True)
                with suppress(Exception):
                    execution.run("deposit.exchange.abortUpload", upload, cleanup=True)
                raise
            except BaseException:
                with suppress(Exception):
                    execution.run("deposit.exchange.abortUpload", upload, cleanup=True)
                raise
    except BaseException:
        # If the abort reply or upload identity was lost, an abandoned writer
        # still becomes collectible as soon as its connection closes.
        with suppress(Exception):
            endpoint.interrupt_upload()
        raise


def _json_fragments(value):
    if isinstance(value, str):
        yield b'"'
        for start in range(0, len(value), 8192):
            text = json.dumps(value[start:start + 8192], ensure_ascii=True)
            yield text[1:-1].encode("ascii")
        yield b'"'
    elif isinstance(value, Mapping):
        yield b"{"
        for index, (key, child) in enumerate(value.items()):
            if not isinstance(key, str):
                raise TypeError("Exchange JSON keys must be strings")
            if index:
                yield b","
            yield from _json_fragments(key)
            yield b":"
            yield from _json_fragments(child)
        yield b"}"
    elif isinstance(value, (list, tuple)):
        yield b"["
        for index, child in enumerate(value):
            if index:
                yield b","
            yield from _json_fragments(child)
        yield b"]"
    else:
        yield json.dumps(value, allow_nan=False).encode("ascii")


def _json_blocks(value):
    buffer = bytearray()
    for fragment in _json_fragments(value):
        if len(buffer) + len(fragment) > CHUNK_BYTES:
            yield bytes(buffer)
            buffer.clear()
        buffer.extend(fragment)
    if buffer:
        yield bytes(buffer)


def stage_snapshot(endpoint, snapshot, *, resources=None, resource_source=None):
    """Encode structured input and send its resource providers without creating a ZIP."""
    if not isinstance(snapshot, Mapping):
        snapshot = from_networkx(snapshot)
    manifest, graph, history = snapshot["manifest"], snapshot["graph"], snapshot.get("history")
    if not isinstance(manifest, Mapping) or not isinstance(graph, Mapping):
        raise TypeError("Exchange manifest and graph must be mappings")
    manifest = {key: value for key, value in manifest.items() if key not in {"files", "packageId", "depositVersion"}}
    if resources is not None and not isinstance(resources, Mapping):
        raise TypeError("Exchange resources must map member names to providers")
    explicit = resources if resources is not None else {}
    if resource_source is not None:
        if isinstance(resource_source, ExchangeBundle):
            namespace = resource_source._source_namespace()
        else:
            from .store import Store
            if not isinstance(resource_source, Store):
                raise TypeError("Exchange resource source must be an authenticated Store or bundle")
            namespace = resource_source.namespace_id
        if namespace != manifest.get("sourceNamespaceId"):
            raise ValueError("Resource source belongs to another Namespace")
    with _intake(endpoint, "snapshot", {"includeHistory": history is not None}) as (execution, upload, batch_size):
        _upload(execution, upload, "manifest", _json_blocks(manifest), batch_size)
        _upload(execution, upload, "graph", _json_blocks(graph), batch_size)
        if history is not None:
            _upload(execution, upload, "history", _json_blocks(history), batch_size)
        for entry, source in explicit.items():
            if not isinstance(entry, str) or not _RESOURCE.fullmatch(entry):
                raise ValueError("Resource providers must use content-addressed member names")
            with _provider(source) as stream:
                _upload(execution, upload, entry, _stream_blocks(stream), batch_size)
        staged = set(explicit)
        for record in graph.get("resources", ()):
            if not isinstance(record, Mapping) or not isinstance(record.get("entry"), str):
                raise TypeError("Exchange resource records must identify a member")
            entry = record["entry"]
            if entry in explicit:
                continue
            if isinstance(resource_source, ExchangeBundle):
                if entry in staged:
                    continue
                provider = lambda: resource_source.open_resource(entry)
            elif resource_source is not None:
                reader = resource_source._open_import_resource(record, read=entry not in staged)
                if reader is None:
                    continue
                provider = lambda: reader
            else:
                raise ValueError(f"No content provider for Exchange resource {entry!r}")
            with _provider(provider) as stream:
                _upload(execution, upload, entry, _stream_blocks(stream), batch_size)
                staged.add(entry)
        return execution.run("deposit.exchange.finishUpload", upload)


def package_for_target(bundle, endpoint):
    """Hand off a still-authorized local grant, or verify an opaque relay."""
    try:
        same_actor_and_server = bundle._live_identity() == endpoint.live_identity()
    except (DepositError, TransportError):
        same_actor_and_server = False
    if same_actor_and_server:
        try:
            start = endpoint.call("deposit.exchange.readChunk", *bundle.source.values(), None, "package", 0, 1)
            if not isinstance(start, dict) or not isinstance(start.get("leaseId"), str):
                raise _invalid("Invalid Exchange grant response")
        except (DepositError, TransportError):
            # No destination action has been submitted. Relay still requires
            # every byte to be authorized by the independent source endpoint.
            pass
        else:
            return bundle.source
    with bundle.open_package_stream() as reader:
        verified = stage_zip(endpoint, reader)
    if verified.get("bytes") != bundle._reference["bytes"]:
        with suppress(Exception):
            endpoint.call("deposit.exchange.discard", verified["packageId"], verified["grant"])
        raise DepositError("RESOURCE_CORRUPT", "Receiving package length differs from the source")
    return {name: verified[name] for name in ("packageId", "grant")}


@contextmanager
def _archive(bundle):
    with tempfile.TemporaryFile() as staging, bundle.open_package_stream() as source:
        copyfileobj(source, staging, CHUNK_BYTES)
        with ZipFile(staging) as archive:
            yield archive


def materialize_snapshot(bundle):
    """Read a staged current-graph snapshot from its ZIP."""
    with _archive(bundle) as archive:
        with archive.open("manifest.json") as stream:
            manifest = json.load(stream)
        with archive.open("graph.json") as stream:
            graph = json.load(stream)
        return {"manifest": manifest, "graph": graph}
