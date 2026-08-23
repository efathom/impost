"""OpenAI-compatible API shims (impost F7).

Translation-only modules that mount additional FastAPI routers re-shaping
impost's native wire schema into the vocabulary expected by third-party
client SDKs (OpenAI Assistants v2, etc.). Lives in its own package to
keep the surface area visibly opt-in -- compat shims are NOT part of
impost's stable public API; they exist so impost can play host to clients
written against an external SDK without making impost's native surface
conform to those quirks.

Standing rule: compat modules MUST NOT depend on voussoir / ctxforge.
They are pure REST translators -- their job is to map URL paths +
request/response shapes to impost's existing storage + REST layer.
"""

from __future__ import annotations
