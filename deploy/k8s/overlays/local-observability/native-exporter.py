"""Read the five Local Matching status documents and export diagnostic gauges."""

import asyncio
import http.client
import io
import json
import re

TARGETS = tuple((f"matching-{partition}.matching-headless", 8081) for partition in range(5))
SOURCE_TIMEOUT_SECONDS = 1.0
REQUEST_TIMEOUT_SECONDS = 2.0
METRICS_PORT = 9109
MAX_HEADER_BYTES = 8192
MAX_DOCUMENT_BYTES = 16384
MAX_CONCURRENT_CLIENTS = 8
MAX_SIGNED_64 = (1 << 63) - 1
RUNTIME_STATES = ("NOT_READY", "RUNNING", "READY", "STOPPED", "FAILED")
PARTITION_STATES = ("AWAITING_OPEN", "OPEN", "CLOSED", "FAILED_CLOSED")
METRIC_PREFIX = "simplematch_matching_"
METRICS = (
    "source_up", "updated_at_epoch_ms", "runtime_ready", "partition_open",
    "input_ring_capacity", "input_ring_occupancy", "input_ring_high_watermark",
    "output_ring_capacity", "output_ring_occupancy", "output_ring_high_watermark", "pending_inputs",
    "pending_publications", "pending_publications_capacity",
    "highest_contiguous_completed_offset", "next_commit_offset",
    "ownership_permitted", "recovery_complete",
)


def require(condition):
    if not condition:
        raise ValueError("Invalid Matching observation")


def object_field(document, key):
    value = document[key]
    require(type(value) is dict)
    return value


def integer(document, key, minimum=0, maximum=MAX_SIGNED_64):
    value = document[key]
    require(type(value) is int and minimum <= value <= maximum)
    return value


def text_field(document, key):
    value = document[key]
    require(type(value) is str and bool(value.strip()))
    return value


def boolean(document, key):
    value = document[key]
    require(type(value) is bool)
    return int(value)


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result)
        result[key] = value
    return result


def reject_constant(_):
    raise ValueError("Invalid JSON constant")


def validate_identity(admission, partition):
    require(integer(admission, "partition_id") == partition)
    # Local Kubernetes holders contain POD_NAME:POD_UID:process_incarnation_hex.
    owner = text_field(admission, "owner_id").split(":")
    require(len(owner) == 3 and owner[0] == f"matching-{partition}")
    require(re.fullmatch(r"[A-Za-z0-9-]+", owner[1]) is not None)
    require(re.fullmatch(r"[0-9a-f]{32}", owner[2]) is not None)
    identity = object_field(admission, "identity")
    artifact = object_field(identity, "artifact")
    require(re.fullmatch(r"market-reference-[0-9]{4}-[0-9]{2}-[0-9]{2}",
                         text_field(artifact, "id")) is not None)
    require(re.fullmatch(r"[0-9a-f]{64}", text_field(artifact, "content_sha256")) is not None)
    require(re.fullmatch(r"sha256:[0-9a-f]{64}",
                         text_field(identity, "matching_image_identity")) is not None)
    require(integer(identity, "command_schema_version") == 1)
    require(integer(identity, "event_schema_version") == 1)
    text_field(identity, "trading_session_id")
    text_field(identity, "matching_algorithm_version")


def sample(name, partition, value):
    return f'{METRIC_PREFIX}{name}{{partition="{partition}"}} {value}'


def state_flag(document, key, states, expected):
    state = text_field(document, key)
    require(state in states)
    return int(state == expected)


def ring_samples(document, ring, partition):
    values = object_field(document, f"{ring}_ring")
    capacity = integer(values, "capacity", minimum=1)
    return [sample(f"{ring}_ring_capacity", partition, capacity),
            sample(f"{ring}_ring_occupancy", partition, integer(values, "occupancy", maximum=capacity)),
            sample(f"{ring}_ring_high_watermark", partition,
                   integer(values, "high_watermark", maximum=capacity))]


def observation_samples(payload, partition):
    document = json.loads(payload.decode("utf-8"), object_pairs_hook=unique_object,
                          parse_constant=reject_constant)
    require(type(document) is dict and integer(document, "schema_version") == 1)
    admission = object_field(document, "admission")
    validate_identity(admission, partition)
    updated = integer(document, "updated_at_epoch_ms", minimum=1)
    samples = [sample("source_up", partition, 1),
               sample("updated_at_epoch_ms", partition, updated),
               sample("runtime_ready", partition,
                      state_flag(document, "runtime_state", RUNTIME_STATES, "READY")),
               sample("partition_open", partition,
                      state_flag(document, "partition_state", PARTITION_STATES, "OPEN"))]
    for ring in ("input", "output"):
        samples.extend(ring_samples(document, ring, partition))
    input_capacity = integer(object_field(document, "input_ring"), "capacity", minimum=1)
    samples.append(sample("pending_inputs", partition,
                          integer(document, "pending_inputs", maximum=input_capacity)))
    publication_capacity = integer(document, "pending_publications_capacity", minimum=1)
    samples.append(sample("pending_publications", partition,
                          integer(document, "pending_publications", maximum=publication_capacity)))
    samples.append(sample("pending_publications_capacity", partition, publication_capacity))
    for key in ("highest_contiguous_completed_offset", "next_commit_offset"):
        if document.get(key) is not None:
            samples.append(sample(key, partition, integer(document, key)))
    for key in ("ownership_permitted", "recovery_complete"):
        samples.append(sample(key, partition, boolean(admission, key)))
    return samples


async def read_document(host, port):
    """Read a bounded HTTP response from the existing static-file status server."""
    reader, writer = await asyncio.open_connection(host, port, limit=MAX_HEADER_BYTES)
    try:
        request = (f"GET /runtime-metrics.json HTTP/1.0\r\nHost: {host}:{port}\r\n"
                   "Connection: close\r\n\r\n")
        writer.write(request.encode("ascii"))
        await writer.drain()
        header = await reader.readuntil(b"\r\n\r\n")
        require(len(header) <= MAX_HEADER_BYTES)
        status, fields = header.split(b"\r\n", 1)
        require(re.fullmatch(rb"HTTP/1\.[01] 200(?: [^\r\n]*)?", status) is not None)
        headers = http.client.parse_headers(io.BytesIO(fields))
        require(not headers.defects and not headers.get_all("Transfer-Encoding"))
        require(not headers.get_all("Content-Encoding"))
        lengths = headers.get_all("Content-Length", [])
        require(len(lengths) == 1 and re.fullmatch(r"[0-9]{1,5}", lengths[0]) is not None)
        length = int(lengths[0])
        require(0 < length <= MAX_DOCUMENT_BYTES)
        return await reader.readexactly(length)
    finally:
        writer.close()


async def collect_partition(partition, endpoint, timeout):
    try:
        # Bound the entire operation, including resolution, connect and body reads.
        async with asyncio.timeout(timeout):
            payload = await read_document(*endpoint)
        return observation_samples(payload, partition)
    except (OSError, ValueError, KeyError, RecursionError, asyncio.IncompleteReadError,
            asyncio.LimitOverrunError, http.client.HTTPException):
        # No stale values, misleading zeros, upstream text or dynamic error labels.
        return [sample("source_up", partition, 0)]


async def collect_metrics(endpoints=TARGETS, timeout=SOURCE_TIMEOUT_SECONDS):
    """Collect exactly five independent observations in parallel for one scrape."""
    require(len(endpoints) == len(TARGETS))
    results = await asyncio.gather(*(collect_partition(partition, endpoint, timeout)
                                     for partition, endpoint in enumerate(endpoints)))
    # Group each family and its type declaration in one contiguous block.
    samples = [line for result in results for line in result]
    lines = []
    for metric in METRICS:
        name = METRIC_PREFIX + metric
        lines.append(f"# TYPE {name} gauge")
        lines.extend(line for line in samples if line.startswith(name + "{"))
    return "\n".join(lines) + "\n"


def send_response(writer, status, body=b""):
    writer.write(f"HTTP/1.1 {status}\r\n"
                 "Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
                 f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode("ascii")
                 + body)


async def serve_request(header, writer, endpoints, timeout):
    method, path, version = header.split(b"\r\n", 1)[0].split(b" ")
    require(version in (b"HTTP/1.0", b"HTTP/1.1"))
    if method != b"GET":
        send_response(writer, "405 Method Not Allowed")
    elif path != b"/metrics":
        send_response(writer, "404 Not Found")
    else:
        send_response(writer, "200 OK", (await collect_metrics(endpoints, timeout)).encode("ascii"))
    await writer.drain()


async def start_metrics_server(host="0.0.0.0", port=METRICS_PORT,
                               endpoints=TARGETS, timeout=SOURCE_TIMEOUT_SECONDS):
    """Permit at most one active request; overlapping scrapes do not multiply source IO."""
    active_request = asyncio.Lock()
    client_slots = asyncio.Semaphore(MAX_CONCURRENT_CLIENTS)

    async def handle(reader, writer):
        if client_slots.locked():
            # Do not let slow partial headers occupy unbounded tasks or buffers.
            writer.close()
            return
        async with client_slots:
            try:
                async with asyncio.timeout(REQUEST_TIMEOUT_SECONDS):
                    header = await reader.readuntil(b"\r\n\r\n")
                    require(len(header) <= MAX_HEADER_BYTES)
                    if active_request.locked():
                        send_response(writer, "503 Service Unavailable")
                        await writer.drain()
                    else:
                        async with active_request:
                            await serve_request(header, writer, endpoints, timeout)
            except (OSError, ValueError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
                # Malformed or abandoned connections cannot retain the scrape slot.
                pass
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass

    return await asyncio.start_server(handle, host, port, limit=MAX_HEADER_BYTES, backlog=8)


async def main():
    async with await start_metrics_server() as server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
