"""Verify the status-to-Prometheus boundary with real loopback HTTP sources."""

import asyncio
import importlib.util
import json
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location(
    "matching_exporter", Path(__file__).resolve().parents[1] / "native-exporter.py")
matching_exporter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(matching_exporter)
collect_metrics = matching_exporter.collect_metrics


def observation(partition):
    # Match encode_matching_runtime_observation and Kubernetes holder identity.
    return {
        "schema_version": 1,
        "updated_at_epoch_ms": 1759626000123,
        "runtime_state": "READY",
        "partition_state": "OPEN",
        "input_ring": {"capacity": 1024, "occupancy": 3, "high_watermark": 16},
        "output_ring": {"capacity": 1048576, "occupancy": 7, "high_watermark": 20},
        "pending_inputs": 4,
        "pending_publications": 5,
        "pending_publications_capacity": 819201,
        "highest_contiguous_completed_offset": 7,
        "next_commit_offset": 8,
        "admission": {
            "partition_id": partition,
            "owner_id": f"matching-{partition}:pod-uid:{'c' * 32}",
            "identity": {
                "trading_session_id": "private-session",
                "artifact": {
                    "id": "market-reference-2026-10-05",
                    "content_sha256": "a" * 64,
                },
                "command_schema_version": 1,
                "event_schema_version": 1,
                "matching_algorithm_version": "stable-least-loaded-v1",
                "matching_image_identity": "sha256:" + "b" * 64,
            },
            "ownership_permitted": True,
            "recovery_complete": True,
        },
    }


class MatchingExporterTest(unittest.IsolatedAsyncioTestCase):
    async def source(self, payload, *, delay=0, status=b"200 OK", declared_length=None,
                     body_delay=0):
        async def respond(reader, writer):
            try:
                request = await reader.readuntil(b"\r\n\r\n")
                if not request.startswith(b"GET /runtime-metrics.json HTTP/"):
                    return
                if delay:
                    await asyncio.sleep(delay)
                length = len(payload) if declared_length is None else declared_length
                writer.write(
                    b"HTTP/1.0 " + status + b"\r\nContent-Length: "
                    + str(length).encode("ascii") + b"\r\n\r\n"
                )
                await writer.drain()
                if body_delay:
                    await asyncio.sleep(body_delay)
                writer.write(payload)
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(respond, "127.0.0.1", 0)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        return ("127.0.0.1", server.sockets[0].getsockname()[1])

    async def endpoints(self, documents):
        return [await self.source(json.dumps(doc).encode()) for doc in documents]

    def assert_unavailable(self, metrics, partition):
        samples = [line for line in metrics.splitlines() if f'partition="{partition}"' in line]
        self.assertEqual(samples, [f'simplematch_matching_source_up{{partition="{partition}"}} 0'])

    async def test_exports_five_owners_with_only_fixed_labels(self):
        metrics = await collect_metrics(await self.endpoints(map(observation, range(5))))
        for partition in range(5):
            self.assertIn(f'simplematch_matching_source_up{{partition="{partition}"}} 1\n', metrics)
        self.assertIn('simplematch_matching_input_ring_occupancy{partition="0"} 3\n', metrics)
        self.assertIn('simplematch_matching_output_ring_occupancy{partition="4"} 7\n', metrics)
        self.assertIn('simplematch_matching_pending_publications{partition="3"} 5\n', metrics)
        self.assertIn('simplematch_matching_pending_publications_capacity{partition="3"} 819201\n', metrics)
        self.assertIn('simplematch_matching_next_commit_offset{partition="2"} 8\n', metrics)
        self.assertIn('simplematch_matching_updated_at_epoch_ms{partition="1"} 1759626000123\n', metrics)
        for line in metrics.splitlines():
            if not line.startswith("#"):
                self.assertRegex(line, r'^simplematch_matching_[a-z_]+\{partition="[0-4]"\} [0-9]+$')
        self.assertNotIn("private-session", metrics)
        self.assertNotIn("pod-uid", metrics)
        self.assertNotIn("market-reference-", metrics)

    async def test_invalid_sources_do_not_suppress_other_owners(self):
        bad_type = observation(1)
        bad_type["input_ring"]["occupancy"] = True
        bad_owner = observation(2)
        bad_owner["admission"]["owner_id"] = f"matching-0:pod-uid:{'c' * 32}"
        bad_identity = observation(3)
        bad_identity["admission"]["identity"]["artifact"]["content_sha256"] = "bad"
        endpoints = await self.endpoints([observation(0), bad_type, bad_owner, bad_identity, observation(2)])
        metrics = await collect_metrics(endpoints)
        self.assertIn('simplematch_matching_source_up{partition="0"} 1\n', metrics)
        for partition in range(1, 5):
            self.assert_unavailable(metrics, partition)

    async def test_rejects_timeout_malformed_oversized_and_non_ok_responses(self):
        duplicate = json.dumps(observation(1)).replace('"schema_version": 1,',
                                                       '"schema_version": 1, "schema_version": 1,')
        endpoints = [
            await self.source(json.dumps(observation(0)).encode(), body_delay=0.3),
            await self.source(duplicate.encode()),
            await self.source(b"{}", declared_length=16385),
            await self.source(b'{"invalid"'),
            await self.source(json.dumps(observation(4)).encode(), status=b"503 Unavailable"),
        ]
        metrics = await asyncio.wait_for(collect_metrics(endpoints, timeout=0.1), 1)
        for partition in range(5):
            self.assert_unavailable(metrics, partition)

    async def test_parallel_scrape_limits_overlapping_requests(self):
        # Each source waits until all five requests have arrived. Sequential collection fails.
        arrived = 0
        all_arrived = asyncio.Event()
        release = asyncio.Event()

        async def respond(reader, writer):
            nonlocal arrived
            try:
                request = await reader.readuntil(b"\r\n\r\n")
                if request.startswith(b"GET /runtime-metrics.json HTTP/"):
                    arrived += 1
                    if arrived == 5:
                        all_arrived.set()
                    await release.wait()
                    body = json.dumps(observation(0)).encode()
                    writer.write(b"HTTP/1.0 200 OK\r\nContent-Length: "
                                 + str(len(body)).encode() + b"\r\n\r\n" + body)
                    await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        source = await asyncio.start_server(respond, "127.0.0.1", 0)
        self.addAsyncCleanup(source.wait_closed)
        self.addCleanup(source.close)
        self.addCleanup(release.set)
        endpoint = source.sockets[0].getsockname()
        server = await matching_exporter.start_metrics_server("127.0.0.1", 0, [endpoint] * 5)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        address = server.sockets[0].getsockname()

        async def scrape():
            reader, writer = await asyncio.open_connection(*address)
            try:
                writer.write(b"GET /metrics HTTP/1.0\r\n\r\n")
                await writer.drain()
                return await reader.read()
            finally:
                writer.close()
                await writer.wait_closed()

        first = asyncio.create_task(scrape())
        try:
            await asyncio.wait_for(all_arrived.wait(), 0.8)
            self.assertTrue((await asyncio.wait_for(scrape(), 0.5)).startswith(b"HTTP/1.1 503"))
        finally:
            release.set()
            response = await asyncio.wait_for(first, 1)
        self.assertTrue(response.startswith(b"HTTP/1.1 200"))
        self.assertEqual(arrived, 5)

    async def test_partial_header_clients_cannot_multiply_active_handlers(self):
        server = await matching_exporter.start_metrics_server(
            "127.0.0.1", 0, await self.endpoints(map(observation, range(5))))
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        address = server.sockets[0].getsockname()
        clients = []
        try:
            for _ in range(8):
                reader, writer = await asyncio.open_connection(*address)
                clients.append((reader, writer))
                writer.write(b"GET /metrics HTTP/1.1\r\n")
                await writer.drain()
            await asyncio.sleep(0.05)

            reader, writer = await asyncio.open_connection(*address)
            clients.append((reader, writer))
            writer.write(b"GET /metrics HTTP/1.0\r\n\r\n")
            await writer.drain()
            try:
                refused = await asyncio.wait_for(reader.read(), 0.5)
            except ConnectionResetError:
                refused = b""
            self.assertEqual(refused, b"")
        finally:
            for _, writer in clients:
                try:
                    writer.close()
                except OSError:
                    # Early rejection may reset the client transport by design.
                    pass

    async def test_preserves_unconfirmed_ownership_and_unknown_offsets(self):
        document = observation(0)
        document["admission"]["ownership_permitted"] = False
        document["admission"]["recovery_complete"] = False
        document["partition_state"] = "AWAITING_OPEN"
        document["highest_contiguous_completed_offset"] = None
        document["next_commit_offset"] = None
        metrics = await collect_metrics(await self.endpoints([document, *map(observation, range(1, 5))]))
        self.assertIn('simplematch_matching_source_up{partition="0"} 1\n', metrics)
        self.assertIn('simplematch_matching_runtime_ready{partition="0"} 1\n', metrics)
        self.assertIn('simplematch_matching_partition_open{partition="0"} 0\n', metrics)
        self.assertIn('simplematch_matching_ownership_permitted{partition="0"} 0\n', metrics)
        self.assertIn('simplematch_matching_recovery_complete{partition="0"} 0\n', metrics)
        self.assertNotIn('simplematch_matching_next_commit_offset{partition="0"}', metrics)
        self.assertNotIn('simplematch_matching_highest_contiguous_completed_offset{partition="0"}', metrics)

    async def test_pending_capacity_is_required_and_bounds_pressure(self):
        missing = observation(1)
        del missing["pending_publications_capacity"]
        zero = observation(2)
        zero["pending_publications_capacity"] = 0
        overflow = observation(3)
        overflow["pending_publications"] = 819202
        invalid_type = observation(4)
        invalid_type["pending_publications_capacity"] = True
        metrics = await collect_metrics(await self.endpoints(
            [observation(0), missing, zero, overflow, invalid_type]))
        self.assertIn('simplematch_matching_pending_publications_capacity{partition="0"} 819201\n', metrics)
        for partition in range(1, 5):
            self.assert_unavailable(metrics, partition)

    async def test_missing_optional_offset_is_omitted_and_missing_required_field_is_unavailable(self):
        missing_offset = observation(0)
        del missing_offset["next_commit_offset"]
        missing_pressure = observation(1)
        del missing_pressure["pending_publications"]
        metrics = await collect_metrics(await self.endpoints(
            [missing_offset, missing_pressure, *map(observation, range(2, 5))]))
        self.assertIn('simplematch_matching_source_up{partition="0"} 1\n', metrics)
        self.assertNotIn('simplematch_matching_next_commit_offset{partition="0"}', metrics)
        self.assert_unavailable(metrics, 1)

    async def test_metrics_http_endpoint_is_read_only(self):
        self.assertEqual(matching_exporter.METRICS_PORT, 9109)
        server = await matching_exporter.start_metrics_server(
            "127.0.0.1", 0, await self.endpoints(map(observation, range(5))))
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        host, port = server.sockets[0].getsockname()

        async def request(method, path):
            reader, writer = await asyncio.open_connection(host, port)
            try:
                writer.write(f"{method} {path} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())
                await writer.drain()
                return await asyncio.wait_for(reader.read(), 2)
            finally:
                writer.close()
                await writer.wait_closed()

        response = await request("GET", "/metrics")
        self.assertTrue(response.startswith(b"HTTP/1.1 200 OK\r\n"))
        self.assertIn(b"Content-Type: text/plain; version=0.0.4", response)
        self.assertIn(b'simplematch_matching_source_up{partition="4"} 1\n', response)
        self.assertTrue((await request("POST", "/metrics")).startswith(b"HTTP/1.1 405"))
        self.assertTrue((await request("GET", "/other")).startswith(b"HTTP/1.1 404"))


if __name__ == "__main__":
    unittest.main()
