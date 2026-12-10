import os
import sys

# Ensure worker/ is on sys.path so pytest works whether run from repo root or worker/
sys.path.insert(0, os.path.dirname(__file__))

import inference_pb2
from server import InferenceServicer


class FakeContext:
    """Minimal gRPC context stub for unit-testing active vs. cancelled streams."""

    def __init__(self, active: bool = True):
        self._active = active

    def is_active(self) -> bool:
        return self._active


def test_health_check_returns_healthy():
    servicer = InferenceServicer(worker_id="test-worker", token_delay_ms=0)
    resp = servicer.HealthCheck(inference_pb2.HealthRequest(), FakeContext())
    assert resp.healthy is True
    assert resp.inflight_requests == 0


def test_generate_respects_max_tokens_and_sets_is_final():
    servicer = InferenceServicer(worker_id="test-worker", token_delay_ms=0)
    req = inference_pb2.GenerateRequest(
        request_id="req-unit-1",
        model="mock-llama",
        prompt="hello",
        max_tokens=4,
    )
    chunks = list(servicer.Generate(req, FakeContext()))

    assert len(chunks) == 4
    assert all(c.request_id == "req-unit-1" for c in chunks)
    assert chunks[-1].is_final is True
    assert all(not c.is_final for c in chunks[:-1])
    # Verify cleanup ran after stream finished
    assert servicer.HealthCheck(inference_pb2.HealthRequest(), FakeContext()).inflight_requests == 0


def test_generate_releases_inflight_on_client_cancel():
    servicer = InferenceServicer(worker_id="test-worker", token_delay_ms=0)
    req = inference_pb2.GenerateRequest(
        request_id="req-cancel-1",
        model="mock-llama",
        prompt="hello",
        max_tokens=10,
    )
    gen = servicer.Generate(req, FakeContext())

    # Consume 2 tokens, then close the generator (simulates gRPC GeneratorExit on cancel)
    next(gen)
    next(gen)
    gen.close()

    # Inflight count must return to 0 with no leaked slot
    assert servicer.HealthCheck(inference_pb2.HealthRequest(), FakeContext()).inflight_requests == 0
