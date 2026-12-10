import argparse
from concurrent import futures
import logging
import threading
import time
import grpc

from backends import MLXBackend, MockBackend
import inference_pb2
import inference_pb2_grpc

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class InferenceServicer(inference_pb2_grpc.InferenceServiceServicer):

    def __init__(self, worker_id: str, token_delay_ms: int = 50, backend=None):
        self.worker_id = worker_id
        # Default to MockBackend so existing unit tests keep passing unchanged
        self.backend = backend if backend is not None else MockBackend(token_delay_ms=token_delay_ms)
        self._lock = threading.Lock()
        self._inflight = 0

    def HealthCheck(self, request, context):
        with self._lock:
            active_count = self._inflight
        return inference_pb2.HealthResponse(
            healthy=True,
            inflight_requests=active_count,
        )

    def Generate(self, request, context):
        start_time = time.perf_counter()

        with self._lock:
            self._inflight += 1
            active_count = self._inflight

        logger.info(
            "[%s] Starting request_id=%s model=%s inflight=%d",
            self.worker_id, request.request_id, request.model, active_count,
        )

        completed = False
        try:
            # 1-token lookahead lets us mark the true final token with is_final=True
            # even when we don't know an LLM's output length ahead of time.
            token_iter = iter(self.backend.stream(request.prompt, request.max_tokens))
            prev = next(token_iter, None)

            if prev is not None:
                i = 0
                for nxt in token_iter:
                    if not context.is_active():
                        logger.info("[%s] Client disconnected (request_id=%s); stopping.", self.worker_id, request.request_id)
                        return

                    worker_ttft_ms = int((time.perf_counter() - start_time) * 1000) if i == 0 else 0
                    yield inference_pb2.ChunkMessage(
                        request_id=request.request_id,
                        token=prev,
                        is_final=False,
                        worker_ttft_ms=worker_ttft_ms,
                    )
                    prev = nxt
                    i += 1

                if context.is_active():
                    worker_ttft_ms = int((time.perf_counter() - start_time) * 1000) if i == 0 else 0
                    yield inference_pb2.ChunkMessage(
                        request_id=request.request_id,
                        token=prev,
                        is_final=True,
                        worker_ttft_ms=worker_ttft_ms,
                    )

            completed = True
        finally:
            with self._lock:
                self._inflight -= 1
                remaining = self._inflight

            status = "completed" if completed else "cancelled/aborted"
            logger.info(
                "[%s] Finished request_id=%s status=%s inflight=%d",
                self.worker_id, request.request_id, status, remaining,
            )


def serve(port: int, backend_name: str, model_id: str, delay_ms: int):
    worker_id = f"worker-{port}-{backend_name}"
    if backend_name == "mlx":
        logger.info("[%s] Loading 4-bit quantized model %s on Apple Silicon...", worker_id, model_id)
        backend = MLXBackend(model_id=model_id)
    else:
        backend = MockBackend(token_delay_ms=delay_ms)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    inference_pb2_grpc.add_InferenceServiceServicer_to_server(
        InferenceServicer(worker_id=worker_id, backend=backend),
        server,
    )

    address = f"[::]:{port}"
    server.add_insecure_port(address)
    server.start()
    logger.info("[%s] gRPC server listening on %s", worker_id, address)

    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        logger.info("[%s] Shutting down server...", worker_id)
        server.stop(grace=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Mock/MLX gRPC Inference Worker")
    parser.add_argument("--port", type=int, default=50051, help="Port to listen on")
    parser.add_argument("--backend", choices=["mock", "mlx"], default="mock", help="Inference backend")
    parser.add_argument(
        "--model",
        default="mlx-community/Qwen2.5-0.5B-Instruct-4bit",
        help="Hugging Face MLX model ID (used when --backend mlx)",
    )
    parser.add_argument("--delay-ms", type=int, default=50, help="Mock per-token delay in ms")
    args = parser.parse_args()
    serve(port=args.port, backend_name=args.backend, model_id=args.model, delay_ms=args.delay_ms)
