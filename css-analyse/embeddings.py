"""Embedding backends: local 768-d (default) or Azure OpenAI (PutCssVector-compatible).

Local default model matches multilingual NATO/Baltic sim text without API keys:
  paraphrase-multilingual-mpnet-base-v2 → 768 dimensions (cosine).

Azure path mirrors NiFi PutCssVector: text-embedding-3-large with dimensions=768.
"""
from __future__ import annotations

import os
from abc import ABC, abstractmethod
from typing import Sequence

LOCAL_MODEL = os.environ.get(
    "LOCAL_EMBEDDING_MODEL",
    "paraphrase-multilingual-mpnet-base-v2",
)
EMBEDDING_DIM = int(os.environ.get("EMBEDDING_DIMENSIONS", "768"))


class EmbeddingBackend(ABC):
    dimension: int = EMBEDDING_DIM

    @abstractmethod
    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        ...

    @abstractmethod
    def describe(self) -> str:
        ...


class LocalSentenceTransformerBackend(EmbeddingBackend):
    """CPU/GPU local inference — preferred for batch reindex on CML."""

    def __init__(self, model_name: str | None = None, device: str | None = None) -> None:
        from sentence_transformers import SentenceTransformer

        name = model_name or LOCAL_MODEL
        self._model = SentenceTransformer(name, device=device or None)
        dim = self._model.get_sentence_embedding_dimension()
        if dim is None or dim != EMBEDDING_DIM:
            raise ValueError(
                f"Model {name} has dimension {dim}, expected EMBEDDING_DIMENSIONS={EMBEDDING_DIM}"
            )
        self.dimension = dim

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        vectors = self._model.encode(
            list(texts),
            normalize_embeddings=True,
            show_progress_bar=False,
            convert_to_numpy=True,
        )
        return [v.tolist() for v in vectors]

    def describe(self) -> str:
        return f"local:{LOCAL_MODEL}@{self.dimension}"


class AzureOpenAIBackend(EmbeddingBackend):
    def __init__(self) -> None:
        from openai import AzureOpenAI

        endpoint = os.environ["AZURE_OPENAI_ENDPOINT"].strip()
        api_key = os.environ["AZURE_OPENAI_API_KEY"].strip()
        api_version = os.environ.get("AZURE_OPENAI_API_VERSION", "2024-02-01")
        self._deployment = os.environ.get(
            "AZURE_OPENAI_EMBEDDING_DEPLOYMENT",
            "cemea-hol-text-embedding-3-large",
        )
        self._client = AzureOpenAI(
            azure_endpoint=endpoint,
            api_key=api_key,
            api_version=api_version,
        )
        self.dimension = EMBEDDING_DIM

    def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        resp = self._client.embeddings.create(
            input=list(texts),
            model=self._deployment,
            dimensions=self.dimension,
        )
        ordered = sorted(resp.data, key=lambda d: d.index)
        return [item.embedding for item in ordered]

    def describe(self) -> str:
        return f"azure:{self._deployment}@{self.dimension}"


def build_embedding_backend() -> EmbeddingBackend:
    provider = (os.environ.get("EMBEDDING_PROVIDER") or "local").strip().lower()
    if provider in ("local", "sentence-transformers", "cpu"):
        return LocalSentenceTransformerBackend()
    if provider in ("azure", "azureopenai", "azure_openai"):
        return AzureOpenAIBackend()
    raise ValueError(
        f"Unknown EMBEDDING_PROVIDER={provider!r} (use local or azure)"
    )