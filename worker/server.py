import argparse
from concurrent import futures
import logging
import threading
import time
import grpc

import inference_pb2
import inference_pb2_grpc

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class InferenceServicer(inference_pb2_grpc.InferenceServiceServicer):

    def __init__(self, worker_id: str, token_delay_ms: int = 50):
        self.worker_id = worker_id
        self.token_delay_s = token_delay_ms / 1000.0
        self._lock = threading.Lock()
        self._inflight = 0

    def generate_mock_tokens(self, max_tokens: int) -> list[str]:
        tokens = [
            "I", "am", "testing", "the", "token", "generation",
            "limits", "and", "putting", "a", "max", "cap", "."
        ]
        if max_tokens > 0:
            return tokens[:max_tokens]
        return tokens

    # Background health probe called periodically by the Go router
    def HealthCheck(self, request, context):
        with self._lock:
            active_count = self._inflight
        return inference_pb2.HealthResponse(
            healthy=True,
            inflight_requests=active_count,
        )

    def Generate(self, request, context):
        start_time = time.perf_counter()
        tokens = self.generate_mock_tokens(request.max_tokens)
        total_tokens = len(tokens)

        with self._lock:
            self._inflight += 1
            active_count = self._inflight

        logger.info(
            "[%s] Starting request_id=%s model=%s inflight=%d",
            self.worker_id, request.request_id, request.model, active_count,
        )

        completed = False
        try:
            for i, token in enumerate(tokens):
                if not context.is_active():
                    logger.info("[%s] Client disconnected (request_id=%s); stopping.", self.worker_id, request.request_id)
                    return

                time.sleep(self.token_delay_s)

                worker_ttft_ms = int((time.perf_counter() - start_time) * 1000) if i == 0 else 0
                is_final = (i == total_tokens - 1)

                yield inference_pb2.ChunkMessage(
                    request_id=request.request_id,
                    token=token,
                    is_final=is_final,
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


def serve(port: int, delay_ms: int):
    worker_id = f"worker-{port}"
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    inference_pb2_grpc.add_InferenceServiceServicer_to_server(
        InferenceServicer(worker_id=worker_id, token_delay_ms=delay_ms),
        server,
    )

    address = f"[::]:{port}"
    server.add_insecure_port(address)
    server.start()
    logger.info("[%s] gRPC server listening on %s (delay=%dms)", worker_id, address, delay_ms)

    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        logger.info("[%s] Shutting down server...", worker_id)
        server.stop(grace=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Mock/LLM gRPC Inference Worker")
    parser.add_argument("--port", type=int, default=50051, help="Port to listen on")
    parser.add_argument("--delay-ms", type=int, default=50, help="Simulated per-token delay in ms")
    args = parser.parse_args()
    serve(port=args.port, delay_ms=args.delay_ms)
