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

    def __init__(self):
        # Shared worker-level metric (safe across threads only when guarded by a lock)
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

    def Generate(self, request, context):
        start_time = time.perf_counter()
        tokens = self.generate_mock_tokens(request.max_tokens)
        total_tokens = len(tokens)

        with self._lock:
            self._inflight += 1
            active_count = self._inflight

        logger.info(
            "Starting request_id=%s model=%s inflight=%d",
            request.request_id, request.model, active_count,
        )

        completed = False
        try:
            for i, token in enumerate(tokens):
                if not context.is_active():
                    logger.info("Client disconnected (request_id=%s); stopping stream.", request.request_id)
                    return

                time.sleep(0.05)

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
            # Guaranteed to run on normal finish, error, OR client cancel (GeneratorExit)
            with self._lock:
                self._inflight -= 1
                remaining = self._inflight

            status = "completed" if completed else "cancelled/aborted"
            logger.info(
                "Finished request_id=%s status=%s inflight=%d",
                request.request_id, status, remaining,
            )


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    inference_pb2_grpc.add_InferenceServiceServicer_to_server(
        InferenceServicer(), server
    )

    port = "[::]:50051"
    server.add_insecure_port(port)
    server.start()
    logger.info("gRPC server started and listening on %s", port)

    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        logger.info("Shutting down server...")
        server.stop(grace=5)


if __name__ == "__main__":
    serve()
