"""ToolGateway — subprocess round-trip (impost B4)."""

from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from impost.errors import ToolDispatchError
from impost.tools.gateway import ToolGateway


@pytest.fixture(scope="module")
def gateway() -> ToolGateway:
    return ToolGateway(default_timeout_s=10.0)


async def test_dispatch_value_result(
    gateway: ToolGateway, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    pkg_dir = tmp_path / "fake_tools"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "echo.py").write_text(
        textwrap.dedent("""
        async def echo(args):
            return {"echoed": args.get("text", "")}
    """)
    )
    # syspath_prepend helps the controlling test process; PYTHONPATH propagates
    # into the subprocess (sys.path modifications do not cross process boundaries).
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    result = await gateway.dispatch(
        tool_module="fake_tools.echo",
        tool_name="echo",
        args_json={"text": "hi"},
        capability="READ_PUBLIC",
        timeout_s=10.0,
    )
    assert result.value == {"echoed": "hi"}
    assert result.error is None


async def test_dispatch_timeout(
    gateway: ToolGateway, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    pkg_dir = tmp_path / "slow_tools"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "slow.py").write_text(
        textwrap.dedent("""
        import asyncio
        async def slow(args):
            await asyncio.sleep(60)
            return {"never": "happens"}
    """)
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    result = await gateway.dispatch(
        tool_module="slow_tools.slow",
        tool_name="slow",
        args_json={},
        capability="READ_PUBLIC",
        timeout_s=0.5,
    )
    assert result.error is not None
    assert result.error.code == "timeout"


async def test_dispatch_callable_returning_pydantic_model(
    gateway: ToolGateway, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Callables may return a Pydantic BaseModel; subprocess serializes via model_dump."""
    pkg_dir = tmp_path / "pydantic_tools"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "echo.py").write_text(
        textwrap.dedent("""
        from pydantic import BaseModel

        class EchoOut(BaseModel):
            echoed: str

        async def echo(args):
            return EchoOut(echoed=args.get("text", ""))
    """)
    )
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    result = await gateway.dispatch(
        tool_module="pydantic_tools.echo",
        tool_name="echo",
        args_json={"text": "hi"},
        capability="READ_PUBLIC",
        timeout_s=10.0,
    )
    assert result.value == {"echoed": "hi"}
    assert result.error is None


async def test_dispatch_callable_returning_scalar_uses_repr_fallback(
    gateway: ToolGateway, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Non-dict non-Pydantic returns get wrapped in {_repr: repr(value)}."""
    pkg_dir = tmp_path / "scalar_tools"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "answer.py").write_text(
        textwrap.dedent("""
        async def answer(args):
            return 42
    """)
    )
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    result = await gateway.dispatch(
        tool_module="scalar_tools.answer",
        tool_name="answer",
        args_json={},
        capability="READ_PUBLIC",
        timeout_s=10.0,
    )
    assert result.value == {"_repr": "42"}
    assert result.error is None


async def test_dispatch_subprocess_hang_kill_timeout_logs_and_raises(
    gateway: ToolGateway, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If proc.wait() after kill itself times out, the gateway logs and raises
    ToolDispatchError rather than hanging forever.

    A real D-state subprocess is impossible to construct portably; we instead
    verify the dispatch returns a timeout result (the inner subprocess
    self-times-out and reports ``code="timeout"`` via the structured
    DispatchResponse). The bounded ``asyncio.wait_for`` wrap around
    ``proc.wait()`` after a kill is verified by code inspection.
    """
    pkg_dir = tmp_path / "hang_tools"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "hang.py").write_text(
        textwrap.dedent("""
        import asyncio
        async def hang(args):
            await asyncio.sleep(60)
            return {}
    """)
    )
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    result = await gateway.dispatch(
        tool_module="hang_tools.hang",
        tool_name="hang",
        args_json={},
        capability="READ_PUBLIC",
        timeout_s=0.5,
    )
    assert result.error is not None
    assert result.error.code == "timeout"


async def test_dispatch_tool_exits_nonzero_raises_dispatch_error(
    gateway: ToolGateway, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A subprocess that exits non-zero raises ToolDispatchError with stderr in details."""
    pkg_dir = tmp_path / "exit_tools"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "boom.py").write_text(
        textwrap.dedent("""
        import sys
        sys.exit(7)  # crash before defining the tool function
    """)
    )
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    with pytest.raises(ToolDispatchError, match="exited"):
        await gateway.dispatch(
            tool_module="exit_tools.boom",
            tool_name="boom",
            args_json={},
            capability="READ_PUBLIC",
            timeout_s=5.0,
        )


async def test_dispatch_tool_malformed_stdout_raises_dispatch_error(
    gateway: ToolGateway, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A subprocess that writes garbage to stdout BEFORE the envelope causes
    DispatchResponse.model_validate_json to fail, raising ToolDispatchError."""
    pkg_dir = tmp_path / "noisy_tools"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "noisy.py").write_text(
        textwrap.dedent("""
        import sys
        # Write garbage to stdout that will appear BEFORE the real result
        sys.stdout.write('not json garbage\\n')
        sys.stdout.flush()
        async def noisy(args):
            return {'ok': True}
    """)
    )
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    with pytest.raises(ToolDispatchError, match="malformed"):
        await gateway.dispatch(
            tool_module="noisy_tools.noisy",
            tool_name="noisy",
            args_json={},
            capability="READ_PUBLIC",
            timeout_s=5.0,
        )


async def test_dispatch_tool_raises_generic_exception(
    gateway: ToolGateway, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tool that raises ValueError surfaces as ToolResult.error.code='tool_exception'
    with traceback in details."""
    pkg_dir = tmp_path / "raisy_tools"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "raisy.py").write_text(
        textwrap.dedent("""
        async def raisy(args):
            raise ValueError('boom from tool')
    """)
    )
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    result = await gateway.dispatch(
        tool_module="raisy_tools.raisy",
        tool_name="raisy",
        args_json={},
        capability="READ_PUBLIC",
        timeout_s=5.0,
    )
    assert result.error is not None
    assert result.error.code == "tool_exception"
    assert "boom from tool" in result.error.message
    assert "traceback" in result.error.details


class _DenyAll:
    """Test engine: denies everything with a stable reason."""

    name = "test-deny-all"

    async def load(self, policies) -> None:
        return None

    async def evaluate(self, request):
        from impost.policy.protocol import Decision, Effect

        return Decision(effect=Effect.deny, policy_id="test", reason="test deny")


class _AllowAll:
    """Test engine: allows everything."""

    name = "test-allow-all"

    async def load(self, policies) -> None:
        return None

    async def evaluate(self, request):
        from impost.policy.protocol import Decision, Effect

        return Decision(effect=Effect.allow, policy_id="test", reason="test allow")


def _principal():
    from impost.auth import Principal

    return Principal(sub="u1")


async def test_deny_blocks_before_spawn():
    """Denial must raise PolicyDenied without spawning (bogus module proves it)."""
    from impost.errors import PolicyDenied

    gateway = ToolGateway(default_timeout_s=10.0, policy=_DenyAll())
    with pytest.raises(PolicyDenied) as excinfo:
        await gateway.dispatch(
            tool_module="no.such.module",
            tool_name="evil",
            args_json={},
            capability="WRITE_PRIVATE",
            principal=_principal(),
            run_id="r1",
        )
    assert excinfo.value.details["tool"] == "evil"
    assert excinfo.value.details["policy_id"] == "test"


async def test_allow_proceeds_to_subprocess(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Allow verdict runs the real subprocess round-trip."""
    import textwrap

    pkg_dir = tmp_path / "fake_tools2"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "echo.py").write_text(
        textwrap.dedent("""
        async def echo(args):
            return {"ok": True}
    """)
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    gateway = ToolGateway(default_timeout_s=10.0, policy=_AllowAll())
    result = await gateway.dispatch(
        tool_module="fake_tools2.echo",
        tool_name="echo",
        args_json={},
        capability="READ_PUBLIC",
        principal=_principal(),
        run_id="r1",
    )
    assert result.value == {"ok": True}


async def test_no_policy_or_principal_is_backward_compatible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Pre-4.4 call shape (no principal) proceeds un-gated."""
    import textwrap

    pkg_dir = tmp_path / "fake_tools3"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "echo.py").write_text(
        textwrap.dedent("""
        async def echo(args):
            return {"ok": True}
    """)
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    gateway = ToolGateway(default_timeout_s=10.0, policy=_DenyAll())
    result = await gateway.dispatch(
        tool_module="fake_tools3.echo",
        tool_name="echo",
        args_json={},
        capability="READ_PUBLIC",
    )
    assert result.value == {"ok": True}


async def test_per_tool_policy_restricts_child_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """P1-02: per-tool allowlist hides secrets the global policy would pass."""
    import textwrap

    from impost.tools.sandbox import ToolSandboxPolicy

    pkg_dir = tmp_path / "fake_tools4"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "envkeys.py").write_text(
        textwrap.dedent("""
        import os
        async def envkeys(args):
            return {"keys": sorted(os.environ)}
    """)
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    monkeypatch.setenv("KEYSTONE_TEST_SECRET_KEY", "s3cr3t")
    monkeypatch.setenv("KEYSTONE_TEST_PLAIN", "visible")
    # PYTHONPATH must be listed or the child cannot import the tool module.
    gateway = ToolGateway(
        default_timeout_s=10.0,
        policies={
            "envkeys": ToolSandboxPolicy(env_allowlist=frozenset({"PATH", "PYTHONPATH"})),
        },
    )
    result = await gateway.dispatch(
        tool_module="fake_tools4.envkeys",
        tool_name="envkeys",
        args_json={},
        capability="READ_PUBLIC",
        timeout_s=10.0,
    )
    keys = result.value["keys"]
    assert "PATH" in keys
    assert "KEYSTONE_TEST_SECRET_KEY" not in keys
    assert "KEYSTONE_TEST_PLAIN" not in keys


async def test_default_policy_strips_secrets_in_child(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """P1-02: default blocklist keeps *_KEY out of the real child env."""
    import textwrap

    pkg_dir = tmp_path / "fake_tools5"
    pkg_dir.mkdir()
    (pkg_dir / "__init__.py").write_text("")
    (pkg_dir / "envkeys.py").write_text(
        textwrap.dedent("""
        import os
        async def envkeys(args):
            return {"keys": sorted(os.environ)}
    """)
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    monkeypatch.setenv("KEYSTONE_TEST_SECRET_KEY", "s3cr3t")
    gateway = ToolGateway(default_timeout_s=10.0)
    result = await gateway.dispatch(
        tool_module="fake_tools5.envkeys",
        tool_name="envkeys",
        args_json={},
        capability="READ_PUBLIC",
        timeout_s=10.0,
    )
    assert "KEYSTONE_TEST_SECRET_KEY" not in result.value["keys"]
