"""Final-path publication proofs shared by live gates and offline analysis.

Paths are globally unique within a cell. A CSA birth A is joined to its CN
rename A->B, then to B's successful prepare and MANIFEST publication records.
RPC attempt records are diagnostics; a retry is not another logical own.
"""
import collections
import json
from pathlib import Path

LEGACY = "own_at_open"
FINAL = "final_path_batch"


def protocol_for(rows, requested="auto"):
    if requested != "auto":
        if requested not in (LEGACY, FINAL):
            raise ValueError("unknown ownership protocol: " + requested)
        return requested
    return FINAL if any(row.get("event") in ("file_rename", "ownership_publication")
                        for row in rows) else LEGACY


def rpc_attempt_issues(rows, protocol):
    """Validate complete retry chains; keep an in-flight final attempt pending."""
    issues, pending, operations = [], [], collections.defaultdict(list)
    for row in rows:
        if protocol == LEGACY or "terminal" not in row:
            if not row["success"]:
                issues.append({"reason": "ownership RPC failure", "op": row["op"]})
        elif row.get("operation_id"):
            operations[row["operation_id"]].append(row)
        elif not row["terminal"]:
            issues.append({"reason": "nonterminal ownership attempt lacks operation_id", "op": row["op"]})
        elif not row["success"]:
            issues.append({"reason": "terminal ownership RPC failure", "op": row["op"]})
    for operation, attempts in operations.items():
        attempts = sorted(attempts, key=lambda row: row["attempt"])
        receipt = {"operation_id": operation, "op": attempts[0]["op"]}
        if ([row["attempt"] for row in attempts] != list(range(1, len(attempts) + 1)) or
                len({row["op"] for row in attempts}) != 1):
            issues.append(dict(receipt, reason="missing or duplicate ownership RPC attempt"))
            continue
        terminals = [row for row in attempts if row["terminal"]]
        if not terminals:
            pending.append(dict(receipt, reason="ownership RPC terminal attempt missing"))
        elif len(terminals) != 1 or not attempts[-1]["terminal"]:
            issues.append(dict(receipt, reason="ownership RPC attempts after terminal result"))
        elif not terminals[0]["success"]:
            issues.append(dict(receipt, reason="terminal ownership RPC failure"))
    return issues, pending


def publication_rows(path, allow_partial_tail=False, trace_name=None):
    path = Path(path)
    if not path.exists():
        return []
    rows = []
    lines = path.read_text().splitlines(keepends=True)
    for index, line in enumerate(lines):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            if allow_partial_tail and index == len(lines) - 1 and not line.endswith("\n"):
                break
            raise ValueError(f"{path}:{index + 1}: invalid publication trace record")
        if row.get("schema") != 1:
            raise ValueError(f"{path}:{index + 1}: unknown trace schema")
        if row.get("event") in ("file_rename", "ownership_publication"):
            row = dict(row, trace_file=trace_name or str(path), record=index)
            rows.append(row)
    return rows


class PublicationIndex:
    def __init__(self, rows):
        self.renames = collections.defaultdict(list)
        self.targets = collections.defaultdict(list)
        self.phases = collections.defaultdict(list)
        for row in rows:
            if row["event"] == "file_rename":
                self.renames[row["src"]].append(row)
                self.targets[row["path"]].append(row)
            elif row["event"] == "ownership_publication":
                self.phases[row["path"]].append(row)

    def check(self, path):
        original, visited = path, set()
        while path in self.renames:
            if path in visited or len(self.renames[path]) != 1:
                return {"state": "failed", "reason": "ambiguous or cyclic SST rename", "path": original}
            visited.add(path)
            if self.phases[path]:
                return {"state": "failed", "reason": "renamed SST already had ownership publication", "path": original}
            path = self.renames[path][0]["path"]
        if len(self.targets[path]) > 1:
            return {"state": "failed", "reason": "multiple SST births renamed to one final path", "path": original}
        rows = self.phases[path]
        phases = [row["phase"] for row in rows]
        result = {"path": original, "final_path": path, "phases": phases}
        if any(phase not in ("prepared", "published") for phase in phases):
            return dict(result, state="failed", reason="SST publication aborted, uncertain, or unknown")
        if phases == ["prepared", "published"]:
            if (rows[0].get("trace_file"), rows[0]["pid"]) != (rows[1].get("trace_file"), rows[1]["pid"]):
                return dict(result, state="failed", reason="prepare and publish came from different processes")
            return dict(result, state="published", prepared=rows[0], published=rows[1])
        if phases in ([], ["prepared"]):
            return dict(result, state="pending", reason="final-path ownership publication missing")
        return dict(result, state="failed", reason="duplicate or out-of-order ownership publication")


def apply_publication_gate(audit, index, pending_allowed):
    """Complete a physical-file audit using publication records from all CNs."""
    result = dict(audit)
    issues = list(audit["issues"])
    pending = list(audit.get("pending", []))
    proofs, successful, origins = [], 0, collections.Counter()
    for item in audit.get("completed_paths", []):
        proof = index.check(item["path"])
        proofs.append(proof)
        if proof["state"] == "published":
            successful += 1
            origins[item["origin"]] += 1
        elif proof["state"] == "pending" and pending_allowed:
            pending.append(proof)
        else:
            issues.append(proof)
    result.update(issues=issues, valid=not issues, successful_files=successful,
                  origins=dict(origins), publication_proofs=proofs)
    if "complete" in result:
        result.update(pending=pending, complete=not issues and not pending and not audit.get("partial_tail"))
    if "expected_origin" in result:
        result["expected_origin_files"] = origins[result["expected_origin"]]
    return result
