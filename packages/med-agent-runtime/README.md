# `med-agent-runtime`

Shared async execution runtime built on `med-agent-core`:

- `tokenizers`: Offline exact token counting (bundled Gemma 4 SentencePiece asset + OpenAI `tiktoken`).
- `patient_ledger_cache`: Memory-only bounded LRU cache with per-key single-flight locks and ETag revalidation.
- `model_provisioner`: On-demand GGUF download and SHA-256 verification against pinned Hugging Face manifests.
- `southbound`: Unified OpenAI-compatible inference client for `llama.cpp` Router Mode, Ollama, OpenRouter, and Grata.
- `profiles`, `prompt_loader`, `pipeline`: Execution-mode compilation and Named-SSE answer/review/in-depth turn orchestration.
