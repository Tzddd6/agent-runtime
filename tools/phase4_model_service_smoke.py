"""Phase 4 smoke verification for Rust-backed ModelService."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import _aios_native  # noqa: E402
from aios.llm_core.model_service import ModelService  # noqa: E402
from cerebrum.llm.apis import LLMQuery  # noqa: E402


def main() -> None:
    ms = ModelService()
    try:
        print(f"extension_path={_aios_native.__file__}")
        print(f"binary_path={ms.binary_path}")
        print(f"parent_pid={os.getpid()}")
        print(f"child_pid={ms.process.pid}")
        print(f"hello={ms._client.hello()}")

        assert ms.process.pid != os.getpid(), "child_pid must differ from parent_pid"
        assert ms.process.is_alive(), "model service child should be alive"

        def call_one(i: int):
            return ms.complete(
                LLMQuery(
                    model="mock-aios-core",
                    messages=[{"role": "user", "content": f"msg-{i}"}],
                )
            )

        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(call_one, range(6)))

        assert len(results) == 6, f"expected 6 results, got {len(results)}"
        for i, resp in enumerate(results):
            assert resp.status_code == 200, f"unexpected status_code {resp.status_code}"
            assert f"msg-{i}" in (resp.response_message or ""), (
                f"missing msg-{i} in {resp.response_message!r}"
            )

        secret = "synthetic-only-private-key"
        with patch.object(json, "dumps", side_effect=AssertionError("key must not enter Python JSON")):
            ms.request(
                "save",
                {
                    "id": "smoke",
                    "provider": "openai",
                    "model": "gpt-4o-mini",
                    "label": "Smoke",
                    "key": secret,
                },
            )
        profiles_payload = ms.request("profiles")
        status_payload = ms.request("status")
        assert secret not in json.dumps(profiles_payload), "secret leaked in profiles"
        assert secret not in json.dumps(status_payload), "secret leaked in status"
        print("concurrent_6way=ok")
        print("profile_redaction=ok")
    finally:
        ms.close()

    assert not ms.process.is_alive(), "model service child should not be alive after close()"
    print("close_check=ok")

    stopped = ModelService()
    try:
        stopped.process.kill()
        stopped.process.join(timeout=3.0)
        assert not stopped.process.is_alive(), "kill did not reap the model service"
        try:
            stopped.complete(LLMQuery(model="mock-aios-core"))
        except RuntimeError:
            pass
        else:
            raise AssertionError("completion succeeded after model service exit")
    finally:
        stopped.close()
    print("kill_and_no_replay=ok")


if __name__ == "__main__":
    main()
