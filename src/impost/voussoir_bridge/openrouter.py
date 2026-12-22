"""OpenRouter-backed factories for opt-in real-LLM e2e smoke tests (impost).

The stub factories in ``testing.py`` exist to keep the F3/F4 replay proofs
deterministic — they emit exact tool-call sequences with fixed token counts.
A live model would break those assertions, so real-LLM coverage lives in a
separate, opt-in smoke test (``tests/e2e/test_openrouter_smoke.py``) that
asserts only completion + non-empty output.

This module sits inside ``voussoir_bridge/`` for the same framework-decoupling
rule as ``testing.py``: voussoir / ctxforge imports stay behind the bridge
boundary, and the e2e test imports nothing from either library.

The provider is OpenRouter (``ctxforge.llm.openrouter_provider``), an
OpenAI-compatible endpoint. voussoir's ``adapter_for(llm)`` routes
``name == "openrouter"`` to the OpenAI wire adapter. Note: ctxforge's live
``OpenAILLMProvider.chat()`` sets ``raw_response=None``, so ``extract_tool_calls``
always returns ``[]`` against the real provider — the smoke agent deliberately
declares no tools, so the loop simply ends its turn and returns the reply.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING
from urllib.parse import urlparse

from ctxforge.llm.openrouter_provider import (
    OPENROUTER_BASE_URL,
    OpenRouterConfig,
    OpenRouterLLMProvider,
)
from voussoir.agent.agent import Agent

if TYPE_CHECKING:
    from voussoir.container import Container

DEFAULT_MODEL = "deepseek/deepseek-v4-flash-0731"


def _validated_base_url(raw: str) -> str:
    parsed = urlparse(raw)
    if parsed.scheme == "https" and parsed.netloc:
        return raw
    if parsed.scheme == "http" and parsed.hostname in {"localhost", "127.0.0.1", "::1"}:
        return raw
    raise ValueError(
        f"OPENROUTER_BASE_URL must use https:// (or http://localhost for local dev), got {raw!r}"
    )


def make_openrouter_provider() -> OpenRouterLLMProvider:
    """Factory for impost.yaml ``llm_providers:`` — no args, returns a live provider.

    Reads ``OPENROUTER_API_KEY`` (required), ``OPENROUTER_MODEL``,
    ``OPENROUTER_BASE_URL``, ``OPENROUTER_HTTP_REFERER``, ``OPENROUTER_SITE_TITLE``
    from the environment, mirroring ``voussoir.container.defaults``. The default
    model is a cheap, fast OpenRouter slug; override it per-run by seeding the
    run's ``model`` column instead.
    """
    api_key = os.environ.get("OPENROUTER_API_KEY")
    if not api_key:
        raise RuntimeError(
            "make_openrouter_provider requires OPENROUTER_API_KEY — set it in the "
            "environment before running the openrouter e2e test"
        )
    base_url = _validated_base_url(os.environ.get("OPENROUTER_BASE_URL") or OPENROUTER_BASE_URL)
    return OpenRouterLLMProvider(
        OpenRouterConfig(
            api_key=api_key,
            model=os.environ.get("OPENROUTER_MODEL") or DEFAULT_MODEL,
            base_url=base_url,
            http_referer=os.environ.get("OPENROUTER_HTTP_REFERER"),
            site_title=os.environ.get("OPENROUTER_SITE_TITLE"),
        )
    )


def make_openrouter_smoke_agent(container: Container) -> Agent:
    """Factory for impost.yaml ``agents:`` — a minimal, tool-less reply agent.

    Receives the runtime-mediated Container from the bridge and returns a fresh
    voussoir Agent. No tools: the smoke test only proves the real-LLM path end
    to end (registry -> subprocess worker -> RuntimeMediatedLLMProvider ->
    OpenRouter -> step ledger -> complete_run), so tool-call extraction (which
    ctxforge's live provider does not yet populate) is never exercised.
    """
    return Agent(
        name="openrouter-smoke",
        instructions=(
            "You are a terse assistant. Answer the user's question in one short "
            "sentence. Do not call any tools."
        ),
        container=container,
    )
