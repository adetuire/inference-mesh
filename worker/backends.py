import threading
import time
from typing import Iterator


class MockBackend:
    """Fast, zero-GPU backend used for unit tests, CI, and router failover tests."""

    def __init__(self, token_delay_ms: int = 50):
        self.token_delay_s = token_delay_ms / 1000.0

    def stream(self, prompt: str, max_tokens: int) -> Iterator[str]:
        tokens = [
            "I", "am", "testing", "the", "token", "generation",
            "limits", "and", "putting", "a", "max", "cap", "."
        ]
        if max_tokens > 0:
            tokens = tokens[:max_tokens]

        for token in tokens:
            if self.token_delay_s > 0:
                time.sleep(self.token_delay_s)
            yield token


class MLXBackend:
    """Real 4-bit quantized LLM backend running natively on Apple Silicon GPU via MLX."""

    def __init__(self, model_id: str = "mlx-community/Qwen2.5-0.5B-Instruct-4bit"):
        # Lazy import so CI/Linux machines without mlx-lm can still run MockBackend tests
        from mlx_lm import load, stream_generate

        self._stream_generate = stream_generate
        self._gpu_lock = threading.Lock()  # Serialize Metal GPU execution per worker process
        self.model, self.tokenizer = load(model_id)

    def stream(self, prompt: str, max_tokens: int) -> Iterator[str]:
        limit = max_tokens if max_tokens > 0 else 128

        # Apply the instruct model's chat template when available
        if hasattr(self.tokenizer, "apply_chat_template") and self.tokenizer.chat_template:
            messages = [{"role": "user", "content": prompt}]
            formatted_prompt = self.tokenizer.apply_chat_template(
                messages, tokenize=False, add_generation_prompt=True
            )
        else:
            formatted_prompt = prompt

        with self._gpu_lock:
            for response in self._stream_generate(
                self.model,
                self.tokenizer,
                prompt=formatted_prompt,
                max_tokens=limit,
            ):
                if response.text:
                    yield response.text
