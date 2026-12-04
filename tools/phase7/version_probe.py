"""Phase 7 data witness. Run this file in a fresh interpreter per version."""

import argparse
from contextlib import contextmanager
from hashlib import sha256
import base64
import importlib
import importlib.machinery
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import sys
import time
from unittest.mock import patch
from zipfile import ZipFile


def digest(data):
    return sha256(data).hexdigest()


def encode(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True)


def check(condition, label):
    if not condition:
        raise AssertionError(label)


def refused(operation, errors, diagnostic=None):
    try:
        operation()
    except errors as exc:
        if diagnostic is not None:
            check(diagnostic in str(exc), f"Unexpected refusal for {diagnostic}: {type(exc).__name__}: {exc}")
    else:
        raise AssertionError(f"Expected refusal: {diagnostic or errors}")


def runtime_entry(project, backend):
    os.environ["AIOS_BACKEND"] = backend
    sys.path.insert(0, str(project))
    module = importlib.import_module("runtime.web")
    entry = Path(module.__file__).resolve()
    check(entry == project / "runtime" / "web.py", "Wrong runtime imported")
    selector = importlib.util.find_spec("aios.backend")
    selected = "python"
    extension = None
    if selector is not None:
        from aios.backend import native_extension, selected_backend

        selected = selected_backend
        if native_extension is not None:
            # Maturin can install a package wrapper around the extension.
            loaded = getattr(native_extension, "_aios_native", native_extension)
            binary = Path(loaded.__file__).resolve()
            check(any(binary.name.endswith(suffix) for suffix in importlib.machinery.EXTENSION_SUFFIXES),
                  "Backend module is not a native extension")
            extension = {"path": str(binary), "sha256": digest(binary.read_bytes()),
                         "api": native_extension.NATIVE_API_VERSION}
    check(selected == backend and (extension is not None) == (backend == "rust"),
          "Requested and selected backends differ")
    return {"pid": os.getpid(), "backend": selected, "web": str(entry),
            "web_sha256": digest(entry.read_bytes()), "native_extension": extension,
            "python_version": sys.version.split()[0]}


@contextmanager
def open_console(data, cgroup_root):
    from runtime.launch import AIOSKernelRuntime
    from runtime.web import NativeConsole

    with AIOSKernelRuntime(storage_root=str(data / "storage"), cgroup_root=cgroup_root) as kernel:
        console = NativeConsole(kernel, data / "jobs")
        try:
            check(not console.model_service.request("status")["configured"],
                  "Phase 7 fixtures require an empty model profile")
            yield kernel, console
        finally:
            console.close()


def make_document(generation):
    note = f"合成附件 {generation} 审计说明"
    document = (
        '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        f'<w:body><w:p><w:r><w:t>{note}</w:t></w:r></w:p></w:body></w:document>'
    )
    buffer = io.BytesIO()
    with ZipFile(buffer, "w") as archive:
        archive.writestr("[Content_Types].xml", "<Types/>")
        archive.writestr("word/document.xml", document.encode("utf-8"))
    return note, buffer.getvalue()


def store_query(kernel, operation, path, **extra):
    from cerebrum.storage.apis import StorageQuery

    response = kernel.execute_request(
        "phase7-storage", StorageQuery(operation_type=operation, params={"path": path, **extra})
    )["response"]
    check(response.status_code == 200 and not response.error, f"LSFS {operation} failed")
    return response.response_message


def counter_write(path, event):
    with path.open("a", encoding="ascii") as sink:
        sink.write(event + "\n")
        sink.flush()
        os.fsync(sink.fileno())


def workflow_plan(counter, uncertain):
    def confirmed(*_):
        counter_write(counter, "confirmed")
        return {"value": 21}

    def continuation(*_):
        counter_write(counter, "effect")
        if uncertain:
            print(encode({"ready": "workflow_effect_durable", "pid": os.getpid(),
                          "counter_sha256": digest(counter.read_bytes())}), flush=True)
            time.sleep(45)
            raise TimeoutError("Phase 7 supervisor did not terminate the process")
        return {"value": 42}

    return [{"id": "confirmed", "handler": confirmed},
            {"id": "continuation", "depends_on": ["confirmed"], "handler": continuation}]


def complete_workflow(engine, data, generation):
    identity = f"{generation}-completed"
    counter = data / f"{identity}.count"
    check(not counter.exists(), "Workflow counter already exists")
    result = engine.run_workflow(identity, workflow_plan(counter, False), max_workers=1)
    check(result["states"] == {"confirmed": "succeeded", "continuation": "succeeded"},
          "Seed workflow did not complete")
    check(result["results"]["continuation"] == {"value": 42}, "Seed workflow result differs")
    check(counter.read_text().splitlines() == ["confirmed", "effect"], "Unexpected seed effects")
    saved = engine.load_checkpoint(identity)
    check(bool(saved["plan_signature"]), "Completed checkpoint lacks a plan signature")
    return {"id": identity, "counter": counter.name, "plan_signature": saved["plan_signature"],
            "states": saved["states"], "results": saved["results"]}


def seed_process_state(kernel, console, generation, owner, peer, lsfs):
    note = kernel.memory_manager.add_memory("合成进程便签", user_id=generation, agent_id=owner)
    check(kernel.memory_manager.get_memory(note.memory_id).content == "合成进程便签",
          "Process-local memory note was not readable")
    message = kernel.ipc_manager.send(owner, peer, {"phase7": generation})
    check(kernel.ipc_manager.receive(peer)[0]["message_id"] == message["message_id"],
          "Process-local IPC message was not readable")

    # Save a synthetic value in the genuine ModelService. No provider call is made.
    profile_id = f"phase7-{generation}"
    saved = console.model_service.request("save", {
        "id": profile_id, "provider": "deepseek", "model": "deepseek-chat",
        "label": "Phase 7 process-only fixture", "key": "phase7-offline-fixture-not-a-credential",
    })
    check(saved["id"] == profile_id and saved["configured"], "Process-local model profile was not created")
    share = json.loads(store_query(kernel, "share", lsfs["path"], target_agent=peer))
    check(bool(share["token"]), "LSFS share was not created for the live process")
    fs = kernel.storage_manager.filesystem
    if hasattr(fs, "_shares") and hasattr(fs, "_versions"):
        target = fs._resolve_path(lsfs["path"])
        check(share["token"] in fs._shares and len(fs._versions[target]) == 1,
              "Python LSFS process-local share mapping or version history was not created")
    return {"memory_id": note.memory_id, "receiver": peer, "profile_id": profile_id}


def check_process_state(kernel, console, record):
    expected = record["process_state"]
    check(kernel.memory_manager.get_memory(expected["memory_id"]) is None,
          "Memory note outlived its process")
    check(kernel.ipc_manager.receive(expected["receiver"]) == [], "IPC queue outlived its process")
    status = console.model_service.request("status")
    check(not status["configured"], "Model configuration outlived its process")
    profiles = console.model_service.request("profiles")
    check(not any(row["id"] == expected["profile_id"] for row in profiles["profiles"]),
          "Synthetic profile outlived its key-holding process")
    fs = kernel.storage_manager.filesystem
    if hasattr(fs, "_shares") and hasattr(fs, "_versions"):
        check(not fs._shares and not fs._versions.get(fs._resolve_path(record["lsfs"]["path"])),
              "Python LSFS mappings or in-memory history outlived their process")


def seed(data, generation, cgroup_root):
    from aios.storage.job_store import JobStore

    owner = f"{generation}-owner"
    peer = f"{generation}-peer"
    chat_id = f"{generation}-chat"
    with open_console(data, cgroup_root) as (kernel, console):
        store = console.conversations.store
        check(not any(row["id"] == chat_id for row in store.listing()), "Generation was already seeded")
        note, document = make_document(generation)
        attachment = console.attachments.upload({
            "conversation_id": chat_id, "name": f"{generation}.docx", "data": base64.b64encode(document).decode("ascii"),
        })
        attachment.update(sha256=digest(document), extracted_text=note,
                          extracted_sha256=digest(note.encode("utf-8")), conversation=chat_id)

        budget = {"calls": 1, "output_tokens": 8192}
        job_id = f"{generation}delivery"
        request = {"conversation_id": chat_id, "request_id": f"{generation}-repair",
                   "prompt": f"修复订单项目并生成交付 {generation}", "mode": "engineering",
                   "project": "order_service", "attachments": [attachment["id"]],
                   "model_budget": budget, "use_knowledge": False, "deterministic_stub": True}
        with patch.object(console.model_service, "complete", side_effect=AssertionError("paid model path invoked")) as forbidden:
            first = console.conversations.submit(request, workflow_id=job_id)
        check(forbidden.call_count == 0, "Cloud service used by the offline engineering fixture")
        check(first["job_id"] == job_id and first["status"] == "succeeded",
              "Engineering fixture failed in the deterministic stub path")
        flat_job = console.detail(job_id)
        raw_zip = console.download_zip(job_id)
        zip_info = {"job_id": job_id, "status": flat_job["status"], "sha256": digest(raw_zip),
                    "source_sha256": flat_job["engineering"]["source_sha256"]}
        check(flat_job["engineering"]["artifact"]["zip_sha256"] == zip_info["sha256"], "ZIP ledger mismatch")

        _, second, duplicate = store.intent(chat_id, f"{generation}-note", f"中文第二轮 {generation}",
                                             job_id=f"{generation}note")
        check(not duplicate, "The new conversation turn must be unique")
        store.update(chat_id, second["request_id"], status="succeeded", answer="记录已验收。")
        running = f"{generation}running"
        _, interrupted, duplicate = store.intent(chat_id, f"{generation}-paused", f"待对账 {generation}",
                                                  job_id=running)
        check(not duplicate and interrupted["status"] == "running", "Missing running intent")
        console.save({"id": running, "preset": "llm", "status": "running", "created": interrupted["created"],
                      "results": {"marker": generation}})
        turns = store.read(chat_id)["turns"]
        turn_records = []
        signature_keys = ("prompt", "mode", "project", "model_budget", "response_tokens", "deep_thinking",
                          "attachments", "use_knowledge", "context_mode")
        for turn in turns:
            signature = {name: turn[name] for name in signature_keys}
            turn_records.append({"request_id": turn["request_id"], "job_id": turn["job_id"],
                                 "signature": signature, "request_sha256": digest(encode(signature).encode("ascii")),
                                 "status": turn["status"], "answer_sha256": digest(turn["answer"].encode("utf-8"))})

        nested = JobStore(data / "nested_jobs")
        nested_jobs = {
            f"{generation}-nested-done": "succeeded",
            f"{generation}-nested-run": "running",
            f"{generation}-nested-cancel": "cancelling",
        }
        for number, (identity, status) in enumerate(nested_jobs.items(), 1):
            nested.save({"id": identity, "created": number, "status": status, "results": {"marker": generation}})

        document_id = f"{generation}-knowledge"
        title = f"业务记录 {generation}"
        body = f"升级档案 {generation}\n中文恢复证据\nwatermark_{generation} preservation"
        old = console.knowledge.save({"id": document_id, "title": title, "body": "旧版本内容"})
        revised = console.knowledge.save({"id": document_id, "title": title, "body": body,
                                          "expected_sha256": old["sha256"]})
        knowledge = {"id": document_id, "sha256": revised["sha256"], "revision": revised["revision"],
                     "stale_sha256": old["sha256"], "title": title, "body": body}
        check(knowledge["revision"] == 2, "Knowledge revision must start at one and advance once")
        console.database.audit(job_id, "phase7_fixture", "confirmed")
        console.database.observe(job_id, {"phase7": generation, "seen": 1})

        context = kernel.context_store
        contexts = []
        for name, value in [("short", {"claim": f"简记 {generation}"}),
                            ("long", {"claim": f"压缩 {generation} " * 120})]:
            identity = context.put(owner, value)
            check(context.put(peer, value) == identity, "Context content addressing changed")
            contexts.append({"kind": name, "id": identity, "value": value})
        context.grant_access_batch([row["id"] for row in contexts], owner, f"{generation}-reader",
                                   retain_holder=True)
        check(context._meta[contexts[0]["id"]]["compressed"] is False, "Small context is not plain JSON")
        check(context._meta[contexts[1]["id"]]["compressed"] is True, "Long context was not compressed")

        rel = f"phase7/{generation}.txt"
        content = f"持久化语义文件 {generation}"
        store_query(kernel, "write", rel, content=content)
        check(store_query(kernel, "read", rel) == content, "LSFS read after write changed content")
        lsfs = {"path": rel, "content": content, "sha256": digest((data / "storage" / rel).read_bytes())}
        process_state = seed_process_state(kernel, console, generation, owner, peer, lsfs)
        workflow = complete_workflow(kernel.workflow_engine, data, generation)
        paths = {"chat": f"conversations/{chat_id}.json", "job": f"jobs/{job_id}.json",
                 "attachment": f"jobs/attachments/{attachment['id']}.bin", "zip": f"jobs/{job_id}_delivery.zip"}
        return {"generation": generation, "chat_id": chat_id, "turns": turn_records,
                "engineering_request": request, "zip": zip_info, "running_flat": running,
                "nested_jobs": nested_jobs, "attachment": attachment, "knowledge": knowledge,
                "contexts": contexts, "lsfs": lsfs, "workflow": workflow, "paths": paths,
                "process_state": process_state, "cloud_calls": forbidden.call_count}


def check_chat(console, record):
    chat_id = record["chat_id"]
    store = console.conversations.store
    original = store.read(chat_id)
    turns = original["turns"]
    check(len(turns) == len(record["turns"]), "Conversation turn count changed after restart")
    for turn, seed_turn in zip(turns, record["turns"]):
        check((turn["request_id"], turn["job_id"]) == (seed_turn["request_id"], seed_turn["job_id"]),
              "Conversation lost ID or linked job")
        signature = seed_turn["signature"]
        check(digest(encode({key: turn[key] for key in signature}).encode("ascii")) == seed_turn["request_sha256"],
              "Conversation request signature changed")
        check(turn["status"] == ("interrupted" if seed_turn["status"] == "running" else seed_turn["status"]),
              "Unexpected conversation status after restart")
        if seed_turn["status"] != "running":
            check(digest(turn["answer"].encode("utf-8")) == seed_turn["answer_sha256"], "Completed answer changed")
        else:
            check(bool(turn["answer"]), "Interrupted conversation must explain no automatic replay")
        prompt = signature["prompt"]
        kwargs = {"mode": signature["mode"], "project": signature["project"],
                  "budget": signature["model_budget"], "response_tokens": signature["response_tokens"],
                  "deep_thinking": signature["deep_thinking"], "attachments": signature["attachments"],
                  "use_knowledge": signature["use_knowledge"], "context_mode": signature["context_mode"]}
        _, reread, duplicate = store.intent(chat_id, turn["request_id"], prompt, **kwargs)
        check(duplicate and reread == turn, "Identical request did not return its prior turn")
        refused(lambda: store.intent(chat_id, turn["request_id"], prompt + " 差异", **kwargs), ValueError)
        refused(lambda: store.intent(chat_id, turn["request_id"], prompt, **(kwargs | {"project": "shipping"})),
                ValueError)
        refused(lambda: store.intent(chat_id, turn["request_id"], prompt,
                                     **(kwargs | {"budget": {"calls": 2, "output_tokens": 8200}})),
                ValueError)
    request = record["engineering_request"]
    with patch.object(console.kernel, "execute_request", side_effect=AssertionError("duplicate performed a syscall")) as execute:
        duplicate_turn = console.conversations.submit(request)
    check(duplicate_turn == turns[0] and execute.call_count == 0, "Engineering duplicate started new work")
    check(store.read(chat_id) == original, "Duplicate request changed persisted conversation")


def check_auxiliary_data(data, kernel, console, record):
    expected = record["attachment"]
    row, raw = console.attachments.read(expected["id"], record["chat_id"])
    for key in ("id", "conversation", "media", "name", "sha256", "size", "extracted_sha256", "extracted_text"):
        check(row[key] == expected[key], f"Attachment metadata mismatch: {key}")
    check(digest(raw) == expected["sha256"], "Attachment byte hash changed")
    refused(lambda: console.attachments.read(expected["id"], "other-conversation"), (ValueError, KeyError))
    check(console.attachments.context([expected["id"]], record["chat_id"])["attachments"][0]["text_excerpt"]
          == expected["extracted_text"], "Extracted document context changed")

    expected_knowledge = record["knowledge"]
    knowledge = console.knowledge.read(expected_knowledge["id"])
    for key in ("id", "title", "body", "sha256", "revision"):
        check(knowledge[key] == expected_knowledge[key], f"Knowledge mismatch: {key}")
    for query in ("中文恢复证据", f"watermark_{record['generation']}"):
        hits = console.knowledge.search(query, limit=24)
        check(any(hit["document_id"] == knowledge["id"] and hit["revision"] == 2
                  and (hit["line_start"], hit["line_end"]) == (1, 3) for hit in hits),
              f"FTS5 did not return expected revision and line span for {query}")
    refused(lambda: console.knowledge.save({"id": knowledge["id"], "title": knowledge["title"], "body": "过期写入",
                                            "expected_sha256": expected_knowledge["stale_sha256"]}), ValueError)
    check(console.knowledge.read(knowledge["id"]) == knowledge, "A refused write changed knowledge")

    job_id = record["zip"]["job_id"]
    audits = [row for row in console.database.recent_audits() if row["job"] == job_id and row["action"] == "phase7_fixture"]
    check(len(audits) == 1 and audits[0]["decision"] == "confirmed", "Committed audit was lost or duplicated")
    with console.database.connect() as database:
        observations = [json.loads(row[0]) for row in database.execute("SELECT data FROM observations WHERE job=?", (job_id,))]
    check(observations.count({"phase7": record["generation"], "seen": 1}) == 1,
          "Committed observation was lost or duplicated")

    generation = record["generation"]
    contexts = kernel.context_store
    for context in record["contexts"]:
        identity = context["id"]
        for role in ("owner", "peer", "reader"):
            check(contexts.get(identity, f"{generation}-{role}") == context["value"],
                  "Allowed context content changed")
        refused(lambda: contexts.get(identity, f"{generation}-stranger"), PermissionError)
        meta = contexts._meta[identity]
        check(set(meta["holders"]) == {f"{generation}-{role}" for role in ("owner", "peer", "reader")},
              "Context holders changed")
        check(meta["compressed"] == (context["kind"] == "long"), "Context compression representation changed")

    lsfs = record["lsfs"]
    check(store_query(kernel, "read", lsfs["path"]) == lsfs["content"], "LSFS logical content changed")
    check(digest((data / "storage" / lsfs["path"]).read_bytes()) == lsfs["sha256"], "LSFS business bytes changed")


def check_workflow(data, engine, expected):
    saved = engine.load_checkpoint(expected["id"])
    for key in ("plan_signature", "states", "results"):
        check(saved[key] == expected[key], f"Completed checkpoint changed {key}")
    path = data / expected["counter"]
    before = path.read_bytes()
    tasks = workflow_plan(path, False)
    resumed = engine.run_workflow(expected["id"], tasks, resume=True, max_workers=1)
    check(resumed["states"] == expected["states"] and resumed["results"] == expected["results"],
          "Succeeded workflow did not reuse confirmed results")
    changed = [tasks[0], tasks[1] | {"phase7_new_parameter": 1}]
    refused(lambda: engine.run_workflow(expected["id"], changed, resume=True, max_workers=1),
            (RuntimeError, ValueError), "plan changed")
    check(path.read_bytes() == before and before.splitlines() == [b"confirmed", b"effect"],
          "Resume or rejected plan repeated a confirmed operation")


def verify(data, records, cgroup_root):
    from aios.storage.job_store import JobStore
    from aios.tool.engineering import verify_delivery_zip_bytes

    check(bool(records), "Verification requires at least one witness record")
    with open_console(data, cgroup_root) as (kernel, console):
        nested = {row["id"]: row for row in JobStore(data / "nested_jobs").load()}
        original_jobs = set(console.jobs)
        original_files = set(console.root.glob("*_delivery.zip"))
        for record in records:
            check_chat(console, record)
            artifact = record["zip"]
            job = console.detail(artifact["job_id"])
            check(job["id"] == artifact["job_id"] and job["status"] == artifact["status"],
                  "Flat completed job changed")
            failed = console.detail(record["running_flat"])
            check(failed["status"] == "interrupted" and failed["results"]["marker"] == record["generation"],
                  "Flat running job did not become interrupted")
            raw = console.download_zip(artifact["job_id"])
            check(digest(raw) == artifact["sha256"], "ZIP bytes changed across versions")
            check(verify_delivery_zip_bytes(raw, artifact["source_sha256"], multi_file=True)["source_tree_sha256"]
                  == artifact["source_sha256"], "ZIP source tree changed")
            for identity, status in record["nested_jobs"].items():
                actual = "interrupted" if status in ("running", "cancelling") else status
                check(nested[identity]["status"] == actual and nested[identity]["results"]["marker"] == record["generation"],
                      f"Nested job {identity} lost original marker or state")
            check_auxiliary_data(data, kernel, console, record)
            check_process_state(kernel, console, record)
            check_workflow(data, kernel.workflow_engine, record["workflow"])
        check(set(console.jobs) == original_jobs and set(console.root.glob("*_delivery.zip")) == original_files,
              "Verification replay added a job or delivery")
        return {"generations": [record["generation"] for record in records],
                "chats": len(console.conversations.store.listing()), "flat_jobs": len(original_jobs),
                "nested_jobs": len(nested), "delivery_zips": len(original_files),
                "database_counts": {key: value for key, value in console.database.status().items()
                                    if key in ("attachments", "observations", "audit_events")},
                "cloud_calls": 0, "replayed_effects": 0, "process_local_state_cleared": True}


def workflow_fault(data, generation, cgroup_root, recover):
    from runtime.launch import AIOSKernelRuntime

    identity = f"{generation}-uncertain"
    counter = data / f"{identity}.count"
    with AIOSKernelRuntime(storage_root=str(data / "storage"), cgroup_root=cgroup_root) as kernel:
        engine = kernel.workflow_engine
        tasks = workflow_plan(counter, True)
        if not recover:
            check(not counter.exists(), "Fault witness already exists")
            engine.run_workflow(identity, tasks, max_workers=1)
            raise AssertionError("Fault workflow exited without supervisor termination")
        checkpoint = engine.load_checkpoint(identity)
        check(checkpoint["states"] == {"confirmed": "succeeded", "continuation": "running"},
              "Fault was not injected at an in-flight checkpoint")
        check(checkpoint["results"]["confirmed"] == {"value": 21}, "Confirmed result lost after termination")
        check(bool(checkpoint["plan_signature"]), "Fault checkpoint has no plan signature")
        before = counter.read_bytes()
        check(before.splitlines() == [b"confirmed", b"effect"], "Unexpected pre-restart effects")
        refused(lambda: engine.run_workflow(identity, tasks, resume=True, max_workers=1), RuntimeError,
                "reconciliation")
        check(counter.read_bytes() == before and engine.load_checkpoint(identity) == checkpoint,
              "Reconciliation refusal altered confirmed state or repeated effects")
        return {"workflow_id": identity, "states": checkpoint["states"], "confirmed": checkpoint["results"],
                "plan_signature": checkpoint["plan_signature"], "requires_reconciliation": True,
                "effects": 2, "replayed_effects": 0, "counter_sha256": digest(before)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", type=Path, required=True)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--backend", choices=("python", "rust"), required=True)
    parser.add_argument("--action", choices=("version", "seed", "verify", "workflow-crash", "workflow-recover"),
                        required=True)
    parser.add_argument("--generation")
    parser.add_argument("--expected", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--cgroup-root")
    args = parser.parse_args()
    if args.action in ("seed", "workflow-crash", "workflow-recover") and not re.fullmatch(
        r"[a-z0-9]{3,20}", args.generation or ""
    ):
        parser.error("--generation requires 3 to 20 lowercase letters or digits")
    if args.action == "verify" and args.expected is None:
        parser.error("verify requires --expected")
    project = args.project_root.resolve(strict=True)
    data = args.data_root.resolve()
    check(Path.cwd().resolve() == project, "Launch the child with project root as its working directory")
    result = {"entry": runtime_entry(project, args.backend), "action": args.action}
    if args.action != "version":
        if args.action in ("seed", "workflow-crash"):
            data.mkdir(parents=True, exist_ok=True)
        check(data.is_dir(), "Data directory does not exist")
    if args.action == "seed":
        result["record"] = seed(data, args.generation, args.cgroup_root)
    if args.action == "verify":
        evidence = json.loads(args.expected.read_text(encoding="utf-8"))
        check(isinstance(evidence, list), "Expected evidence is a JSON list")
        records = [value.get("record", value) for value in evidence]
        result["verification"] = verify(data, records, args.cgroup_root)
    if args.action in ("workflow-crash", "workflow-recover"):
        result["workflow"] = workflow_fault(data, args.generation, args.cgroup_root,
                                            args.action == "workflow-recover")
    result["status"] = "pass"
    line = encode(result)
    if args.output is not None:
        with args.output.open("x", encoding="utf-8") as sink:
            sink.write(line + "\n")
    else:
        print(line, flush=True)


if __name__ == "__main__":
    main()
