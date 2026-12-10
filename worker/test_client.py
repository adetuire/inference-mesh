import time
import grpc

import inference_pb2
import inference_pb2_grpc  # Fixed typo (was inference_pb2_grp)


def run():
    # Open an insecure channel to the server
    with grpc.insecure_channel("localhost:50051") as channel:
        stub = inference_pb2_grpc.InferenceServiceStub(channel)

        # --- Call 1: Consume the full stream ---
        print("=== Call 1: Full Stream ===")
        request1 = inference_pb2.GenerateRequest(  # Matches message GenerateRequest in .proto
            request_id="req-1",
            model="mock-llama",
            prompt="hello",
            max_tokens=0,
        )
        for chunk in stub.Generate(request1):  # Matches rpc Generate in .proto
            print(
                f"token={chunk.token!r} | "
                f"worker_ttft_ms={chunk.worker_ttft_ms} | "  # Matches worker_ttft_ms in .proto
                f"is_final={chunk.is_final}"
            )

        # --- Call 2: Cancel stream after receiving 3 tokens ---
        print("\n=== Call 2: Cancel After 3 Tokens ===")
        request2 = inference_pb2.GenerateRequest(
            request_id="req-2",
            model="mock-llama",
            prompt="hello again",
            max_tokens=0,
        )
        stream = stub.Generate(request2)

        try:
            for count, chunk in enumerate(stream, start=1):
                print(
                    f"[{count}] token={chunk.token!r} | "
                    f"worker_ttft_ms={chunk.worker_ttft_ms} | "
                    f"is_final={chunk.is_final}"
                )
                if count == 3:
                    print("Cancelling stream now...")
                    stream.cancel()  # Sends HTTP/2 RST_STREAM cancellation to server
                    time.sleep(0.2)  # Brief pause so server processes cancel before channel closes
                    break
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.CANCELLED:
                print("Client confirmed stream was cancelled.")
            else:
                raise


if __name__ == "__main__":  # Entry point so running `python test_client.py` executes run()
    run()
