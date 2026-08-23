"""impost LLM provider abstraction — framework-agnostic registry + marker."""

from __future__ import annotations

from impost.llm.protocol import ILLMProvider
from impost.llm.registry import LLMProviderRegistry, LLMProviderSpec

__all__ = ["ILLMProvider", "LLMProviderRegistry", "LLMProviderSpec"]
