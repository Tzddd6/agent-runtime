"""Adapt Python task callables and context permissions to the native DAG executor."""
import json


class NativeRun:
    def __init__(self, workflow, tasks):
        self.workflow = workflow
        self.store = workflow.kernel.context_store
        self.tasks = {}
        self.opaque_results = {}
        self._register(tasks)

    def _register(self, tasks):
        # Recovery may dispatch a declared child whose parent already succeeded.
        for task in tasks:
            self.tasks.setdefault(str(task["id"]), dict(task))
            children = task.get("spawn_tasks")
            if isinstance(children, list):
                self._register(children)

    def uses_syscall(self, task_id):
        return self.tasks[task_id].get("handler") is None

    def execute(self, task_id, dependencies, upstream_json, attempt):
        task = dict(self.tasks[task_id])
        if dependencies or "depends_on" in task:
            task["depends_on"] = dependencies
        output = self.workflow._invoke_task(task, json.loads(upstream_json), attempt)
        if isinstance(output, dict) and isinstance(output.get("spawn_tasks"), list):
            self._register(output["spawn_tasks"])
            # Callables and live SDK objects stay in the executing Python process.
            # The checkpoint and context store receive the portable task descriptions.
            try:
                return json.dumps(output, ensure_ascii=False, allow_nan=False)
            except TypeError:
                children = [self._portable_child(child) for child in output["spawn_tasks"]]
                self.opaque_results[task_id] = output
                output = dict(output, spawn_tasks=children)
        return json.dumps(output, ensure_ascii=False, allow_nan=False)

    @classmethod
    def _portable_child(cls, child):
        child = dict(child)
        child.pop("handler", None)
        query = child.pop("query", None)
        if query is not None and hasattr(query, "to_dict"):
            child["query_data"] = query.to_dict()
        if isinstance(child.get("spawn_tasks"), list):
            child["spawn_tasks"] = [cls._portable_child(item) for item in child["spawn_tasks"]]
        return child

    def store_output(self, owner, raw, authorized):
        return self.store.put(owner, json.loads(raw), authorized_agents=authorized)

    def budget_view(self, identity, reader, budget):
        return json.dumps(self.store.build_budget_view(identity, reader, byte_budget=budget),
                          ensure_ascii=False, allow_nan=False)

    def grant(self, identity, grantor, recipient):
        self.store.grant_access(identity, grantor, recipient)

    def grant_inherited(self, identity, grantor, recipient):
        try:
            self.grant(identity, grantor, recipient)
        except PermissionError:
            pass
