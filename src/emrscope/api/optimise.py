"""Reviewed Spark proposals. The AI provider never gets a checkout, tools or write access."""
import difflib
import hashlib
import json
import os
import re
import selectors
import subprocess
import tarfile
import tempfile
import time
import zipfile
from collections.abc import Callable
from contextlib import contextmanager
from urllib.parse import quote, urlencode
from xml.etree import ElementTree
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from emrscope.api.source import redact_code
from emrscope.config import load_config


def source_owner() -> str:
    """The GitHub owner that source reads and reviewed changes may use. Set source.owner to enable."""
    owner = load_config().source_owner
    if not owner:
        raise ValueError("Set source.owner in emrscope.yaml to read source code.")
    return owner


class Replacement(BaseModel):
    model_config = ConfigDict(extra="forbid")
    path: str = Field(max_length=512)
    before: str = Field(max_length=8000)
    after: str = Field(max_length=8000)


class Edit(Replacement):
    diagnosis: str = Field(min_length=1, max_length=4000)
    rationale: str = Field(default="", max_length=3000)
    risk: str = Field(default="", max_length=1500)
    path: str = ""
    before: str = Field(default="", max_length=8000)
    after: str = Field(default="", max_length=8000)


def parse_edit(answer: str) -> Edit:
    try:
        return Edit.model_validate_json(answer.strip().removeprefix("```json").removesuffix("```").strip())
    except ValidationError:
        raise ValueError("The AI provider did not return a valid proposal. No files changed.") from None


def tiny_task_experiment(summary: dict, stage_id: int, diagnosis: str) -> Edit | None:
    """A reviewable hypothesis, independent of the model's decision not to edit."""
    if "previous_attempt" in summary or not any(
            s.get("stage") == stage_id and s.get("signal") == "tiny tasks" for s in summary.get("signals", [])):
        return None
    pairs = [p for p in summary.get("single_exchange_pairs", []) if p["writer_stage"] == stage_id]
    if len(pairs) != 1 or not pairs[0]["unions"]:
        return None
    pair = pairs[0]
    attempts = [s for s in summary["top_stage_attempts"] if s["stage_id"] == stage_id]
    if len(attempts) != 1:
        return None
    stage = attempts[0]
    parallelism = summary.get("spark_settings", {}).get("default.parallelism", 0)
    if (stage["stage_attempt"] != pair["writer_attempt"] or stage["tasks"] != pair["writer_tasks"]
            or not 1 < parallelism <= stage["tasks"] // 4
            or stage["p95_ms"] is None or stage["p95_ms"] > 100
            or stage["disk_spill_bytes"] != 0 or stage["memory_spill_bytes"] != 0
            or not 0 < (stage["input_bytes"] or 0) <= parallelism * 32 * 1024**2):
        return None

    matches = [(f, op["line"]) for f in summary["stage_source"]["frames"]
               if not f.get("inferred_helper")
               for op in f.get("nearby_candidates", []) if op["operation"] == "repartition"]
    if len(matches) != 1:
        return None
    frame, line = matches[0]
    code = frame.get("code", "")
    if (not code or frame.get("truncated") or not frame["path"].endswith(".scala")
            or not frame["start_line"] <= line <= frame["end_line"]
            or re.search(r"\.(?:coalesce|repartitionByRange|mapPartitions|sortWithinPartitions)\s*\(", code)):
        return None
    # Only a standalone keyed repartition in a writer with one in-scope DataFrame.
    arg = re.match(r"def\s+\w+\(\s*(\w+)\s*:\s*DataFrame\s*\)\s*:\s*Unit\b", code.lstrip())
    before = code.splitlines()[line - frame["start_line"]]
    keyed = re.fullmatch(r"([ \t]+)\.repartition\(\w+\.map\(col\):\s*_\*\)[ \t]*", before)
    if not arg or not keyed:
        return None
    after = f"{keyed[1]}.coalesce({arg[1]}.sparkSession.sparkContext.defaultParallelism)\n{before}"
    return Edit(diagnosis=diagnosis, path=frame["path"], before=before, after=after,
                rationale=f"Stage {stage_id} ran {stage['tasks']:,} tasks (p95 {stage['p95_ms']} ms). "
                          f"SQL {pair['execution_id']} has one keyed exchange; its two stages wrote and read "
                          f"the same {pair['shuffle_bytes']:,} bytes. Test grouping small inputs before "
                          f"{frame['file']}:{line} using Spark default parallelism ({parallelism} here). "
                          "Keep the existing repartition and its keys.",
                risk="This is a hypothesis, not proven attribution. Fewer input tasks can reduce parallelism "
                     "or increase skew on larger inputs. Check task counts, runtime, spill and output equality.")


SOURCE_PATH = re.compile(r"(?:[\w-]+/)*src/main/(scala|java)/(?:[\w-]+/)*[\w-]+\.\1")


def _replacement(edit: Replacement, frames: list[dict], lines: list[str]) -> tuple[int, int, str]:
    if not SOURCE_PATH.fullmatch(edit.path):
        raise ValueError("Only reviewed Scala or Java application source can change.")
    before = edit.before.rstrip("\n")
    after = edit.after.rstrip("\n")
    if not before.strip() or before == after or "\r" in after or "\0" in after:
        raise ValueError("Expected a concrete source change with plain text lines.")
    if any(redact_code(s) != s or "***" in s for s in (before, after)):
        raise ValueError("A redacted code region cannot be patched.")
    size = len(before.split("\n"))
    offsets = [i for i, line in enumerate(lines) if line.rstrip("\r\n") == before.split("\n", 1)[0]
               and "\n".join(s.rstrip("\r\n") for s in lines[i:i + size]) == before]
    if len(offsets) != 1:
        raise ValueError("The proposed lines are not unique in the target commit.")
    start = offsets[0]
    if not any(f["path"] == edit.path and f.get("code") and f["start_line"] <= start + 1
               and start + size <= f["end_line"] and
               f["code"].splitlines()[start + 1 - f["start_line"]:start + 1 - f["start_line"] + size]
               == before.split("\n") for f in frames):
        raise ValueError("The change is outside the reviewed source context.")
    newline = "\r\n" if lines[start].endswith("\r\n") else "\n"
    replacement = after.replace("\n", newline) + newline if after else ""
    return start, start + size, replacement


def reviewed_changes(edits: list[Replacement], frames: list[dict], sources: dict[str, str], base: str) -> dict:
    changes = {}
    for path in sorted({e.path for e in edits}):
        original = sources[path]
        lines = original.splitlines(keepends=True)
        updates = sorted(_replacement(e, frames, lines) for e in edits if e.path == path)
        updated = lines.copy()
        boundary = len(lines)
        for start, end, replacement in reversed(updates):
            if end > boundary:
                raise ValueError("Selected changes overlap. Choose fewer recommendations.")
            updated[start:end] = [replacement] if replacement else []
            boundary = start
        content = "".join(updated)
        if content == original:
            raise ValueError("The selected edits cancel each other out.")
        changes[path] = content
    return _change(sources, changes, base)


def _change(sources: dict[str, str], changes: dict[str, str], base: str) -> dict:
    files, diffs = [], []
    for path, content in sorted(changes.items()):
        original = sources[path]
        files.append({"path": path, "content": content, "original": hashlib.sha256(original.encode()).hexdigest()})
        for line in difflib.unified_diff(original.splitlines(keepends=True), content.splitlines(keepends=True),
                                         "a/" + path, "b/" + path):
            diffs.append(line if line.endswith("\n") else line + "\n\\ No newline at end of file\n")
    diff = "".join(diffs)
    if not diff or len(diff.encode()) > 128 * 1024:
        raise ValueError("Expected a nonempty diff up to 128 KiB. Select fewer changes.")
    if redact_code(diff) != diff:
        raise ValueError("The diff contains sensitive context; select a different change.")
    return {"base": base, "files": files, "diff": diff,
            "digest": hashlib.sha256((base + diff).encode()).hexdigest()}


def bind_change(change: dict, repo: str, branch: str) -> dict:
    digest = hashlib.sha256(json.dumps([repo, branch, change["digest"]]).encode()).hexdigest()
    return {**change, "repo": repo, "branch": branch, "build_sha": change["base"], "digest": digest}


def restore_change(trial: dict, sources: dict[str, str]) -> dict:
    """Reconstruct only the reviewed files, never the user's working tree."""
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        for path, text in sources.items():
            if not SOURCE_PATH.fullmatch(path):
                raise ValueError("Unexpected path in saved experiment.")
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_bytes(text.encode())
        result = subprocess.run(["git", "apply", "--no-index", "--whitespace=nowarn",
                                 *("--include=" + path for path in sources)], cwd=root,
                                input=trial["diff"].encode(), capture_output=True, timeout=15)
        if result.returncode or any(not (root / p).is_file() or (root / p).is_symlink() for p in sources):
            raise ValueError("Cannot apply the saved diff to the pinned source. No changes published.")
        updated = {p: (root / p).read_bytes().decode() for p in sources}
    change = bind_change(_change(sources, updated, trial["build_sha"]), trial["repo"], trial["branch"])
    if change["diff"] != trial["diff"] or change["digest"] != trial["digest"]:
        raise ValueError("Saved diff does not match the reviewed change. No changes published.")
    return change


def reviewed_change(edit: Edit, frames: list[dict], original: str, base: str) -> dict:
    if not edit.risk or not edit.rationale:
        raise ValueError("Expected a concrete change with rationale and risk.")
    return reviewed_changes([edit], frames, {edit.path: original}, base)


@contextmanager
def source_archive(repo: str, sha: str):
    owner = source_owner()
    with tempfile.TemporaryFile() as buf:
        subprocess.run(["gh", "api", "--hostname", "github.com", f"repos/{owner}/{repo}/tarball/{sha}"],
                       stdout=buf, stderr=subprocess.PIPE, check=True, timeout=90)
        buf.seek(0)
        with tarfile.open(fileobj=buf, mode="r:gz") as archive:
            yield archive


def _maven(command: list[str], progress: Callable[[str], None], *, cwd=None, env=None) -> None:
    # Only report recognized milestones. Project plugins can print arbitrary data.
    goals = {"clean": "Cleaning build outputs", "resources": "Copying resources",
             "compile": "Compiling sources", "testCompile": "Compiling tests",
             "test": "Running tests", "integration-test": "Running integration tests",
             "jar": "Packaging JAR", "shade": "Shading JAR", "verify": "Verifying package"}
    downloads = 0
    last = ""

    def report(line: str) -> None:
        nonlocal downloads, last
        line = re.sub(r"\x1b\[[0-9;]*m", "", line)
        message = ""
        if match := re.search(r"\[INFO\] --- \S+:([\w-]+) ", line):
            message = goals.get(match[1], "")
        elif "[INFO] Downloading from " in line:
            downloads += 1
            if downloads == 1 or downloads % 10 == 0:
                message = f"Resolving dependencies and plugins ({downloads} downloads started)"
        elif match := re.search(r"Tests run: (\d+), Failures: (\d+), Errors: (\d+), Skipped: (\d+)", line):
            message = match[0]
        elif "Could not resolve dependencies" in line or "Could not transfer artifact" in line:
            message = "Dependency resolution failed"
        elif "COMPILATION ERROR" in line or "Compilation failed" in line:
            message = "Compilation failed"
        elif "BUILD FAILURE" in line:
            message = "Maven reported BUILD FAILURE"
        if message and message != last:
            progress(message)
            last = message

    deadline = time.monotonic() + 900
    with subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT) as process, selectors.DefaultSelector() as selector:
        try:
            selector.register(process.stdout, selectors.EVENT_READ)
            pending = b""
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not selector.select(remaining):
                    raise subprocess.TimeoutExpired(command, 900)
                chunk = os.read(process.stdout.fileno(), 16384)
                if not chunk:
                    report(pending.decode(errors="replace"))
                    break
                *lines, pending = (pending + chunk).split(b"\n")
                pending = pending[-4096:]
                for line in lines:
                    report(line.decode(errors="replace"))
            result = process.wait(timeout=max(0, deadline - time.monotonic()))
        finally:
            if process.poll() is None:
                process.kill()
    if result:
        raise ValueError(f"Maven exited with code {result}. Check the last build activity before retrying.")


def build(change: dict, destination: Path, main_class: str, *, local: bool, progress: Callable[[str], None]) -> str:
    """Use a fresh pinned checkout, never the user's working tree."""
    image = "emrscope-classifier-build:local"
    if not local:
        progress("Checking the offline Docker image")
        try:
            subprocess.run(["docker", "image", "inspect", image], capture_output=True, check=True, timeout=15)
        except (FileNotFoundError, subprocess.CalledProcessError):
            raise ValueError(f"Start Docker and provision {image}, or approve a local Maven build.") from None
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp) / "source"
        work.mkdir()
        progress("Downloading the pinned source from GitHub")
        with source_archive(change["repo"], change["build_sha"]) as archive:
            progress("Extracting the source into a temporary checkout")
            for item in archive:
                if item.isdir():
                    continue
                if not item.isfile() or item.issym() or item.islnk():
                    raise ValueError("Unsupported entry in the build archive.")
                item.name = item.name.partition("/")[2]
                if not item.name or Path(item.name).is_absolute() or ".." in Path(item.name).parts:
                    raise ValueError("Invalid archive path.")
                archive.extract(item, work, filter="data")
        progress("Checking the source hash and applying the approved diff")
        for patch in change["files"]:
            file = work / patch["path"]
            if hashlib.sha256(file.read_bytes()).hexdigest() != patch["original"]:
                raise ValueError("Source changed since review. Regenerate the proposal.")
            file.write_bytes(patch["content"].encode())
        if local:
            env = {k: os.environ[k] for k in ("HOME", "PATH", "JAVA_HOME", "LANG", "TMPDIR", "USER")
                   if k in os.environ}
            progress("Local: mvn -B clean verify")
            _maven(["mvn", "-B", "clean", "verify"], progress, cwd=work, env=env)
        else:
            progress("Docker: mvn -B -o clean verify")
            _maven(["docker", "run", "--rm", "--pull=never", "--network=none",
                    "--cap-drop=ALL", "--security-opt=no-new-privileges", "--pids-limit=512",
                    "--memory=6g", "--cpus=4", "-v", f"{work}:/project", "-w", "/project",
                    image, "mvn", "-B", "-o", "clean", "verify"], progress)
        progress("Checking Maven test reports")
        targets = list(work.glob("**/target"))
        jars = []
        if any(target.is_symlink() for target in targets):
            raise ValueError("Invalid Maven output directory.")
        ran = 0
        for report in (p for t in targets for p in t.glob("*-reports/TEST-*.xml")):
            if report.parent.is_symlink() or report.is_symlink() or not report.is_file():
                raise ValueError("Invalid test report path.")
            try:
                suite = ElementTree.parse(report).getroot()
            except ElementTree.ParseError:
                raise ValueError("Unreadable Maven test report.") from None
            if suite.findall(".//failure") or suite.findall(".//error"):
                raise ValueError("Maven test report contains a failure.")
            ran += sum(case.find("skipped") is None for case in suite.iter("testcase"))
        if not ran:
            raise ValueError("No executed Maven tests found in target/*-reports. Check the Maven profile.")
        progress(f"{ran} tests passed. Checking the packaged JAR for the main class")
        for jar in (p for t in targets for p in t.glob("*.jar")):
            if jar.is_symlink() or not jar.is_file() or jar.name.startswith("original-"):
                continue
            with zipfile.ZipFile(jar) as archive:
                if main_class.replace(".", "/") + ".class" in archive.namelist():
                    jars.append(jar)
        if len(jars) != 1:
            raise ValueError("Expected exactly one packaged JAR with the original main class.")
        progress("Saving the candidate and computing SHA-256")
        data = jars[0].read_bytes()
        destination.write_bytes(data)
        return hashlib.sha256(data).hexdigest()


def publish(change: dict, comparison: dict, lookup) -> str:
    """Create a new ref only. On retry reconcile an existing ref/PR rather than force-pushing."""
    if not load_config().source_pull_requests:
        raise ValueError("Pull requests are disabled. Set source.pull_requests: true in emrscope.yaml.")
    owner = source_owner()
    repo, target = change["repo"], change["branch"]

    def post(endpoint: str, data: dict) -> dict:
        res = subprocess.run(["gh", "api", "--hostname", "github.com", "--method", "POST",
                              f"repos/{owner}/{repo}/{endpoint}", "--input", "-"], input=json.dumps(data),
                             capture_output=True, text=True, check=True, timeout=30)
        return json.loads(res.stdout)

    branch = "feature/emrscope-" + change["digest"][:16]
    head = lookup(repo, f"git/ref/heads/{quote(target, safe='/')}", missing_ok=True)
    if not head or head["object"]["sha"] != change["base"]:
        raise ValueError("Target branch moved or was deleted. Review a new proposal before publishing.")
    base = lookup(repo, f"commits/{change['base']}")
    if base["sha"] != change["base"]:
        raise ValueError("Unexpected target commit.")
    title = f"Optimise {repo} Spark transformation"
    ref = lookup(repo, f"git/ref/heads/{branch}", missing_ok=True)
    if ref:
        existing = lookup(repo, f"commits/{ref['object']['sha']}")
        expected = []
        for patch in change["files"]:
            data = patch["content"].encode()
            expected.append((patch["path"], hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()))
        if ([p["sha"] for p in existing["parents"]] != [base["sha"]] or
                sorted((f["filename"], f["sha"]) for f in existing["files"]) != sorted(expected)):
            raise ValueError("A different branch already exists. No changes were pushed.")
        query = urlencode({"state": "all", "base": target, "head": f"{owner}:{branch}"})
        pulls = lookup(repo, f"pulls?{query}")
        if pulls:
            if pulls[0]["state"] != "open" or not pulls[0]["draft"]:
                raise ValueError("A non-draft or closed PR already exists for this change.")
            return pulls[0]["html_url"]
    else:
        tree = post("git/trees", {"base_tree": base["commit"]["tree"]["sha"], "tree": [
            {"path": patch["path"], "type": "blob", "mode": "100644", "content": patch["content"]}
            for patch in change["files"]]})
        commit = post("git/commits", {"message": title, "tree": tree["sha"], "parents": [base["sha"]]})
        post("git/refs", {"ref": f"refs/heads/{branch}", "sha": commit["sha"]})
    validation = "Paired replay; configured output comparison passed."
    if comparison["status"] == "completed":
        inputs = "confirmed manually" if comparison.get("inputs_verified") else "not verified"
        outputs = "confirmed manually" if comparison.get("outputs_verified") else "not verified"
        validation = f"Historical baseline. Comparable inputs: {inputs}. Equivalent outputs: {outputs}."
    estimate = comparison.get("cost_estimate") or {}

    def cost(side):
        if (manual := comparison.get(side + "_cost")) is not None:
            return f"${manual} (reviewer)"
        if (amount := estimate.get(side)) is not None:
            return f"${amount} (estimated)"
        return "unavailable"

    costs = f"Compute: baseline {cost('baseline')}, candidate {cost('candidate')}."
    if estimate.get("basis") and (comparison.get("baseline_cost") is None or comparison.get("candidate_cost") is None):
        costs += " " + estimate["basis"]
    timing = "Serverless execution duration" if comparison.get("job_id") else "step elapsed"
    focus = ("Entire execution; stages " + ", ".join(map(str, comparison["stage_ids"]))
             if comparison.get("stage_ids") else f"Stage {comparison['stage']}")
    body = (f"{focus} · EMR replay: {comparison['baseline_s']}s baseline vs "
            f"{comparison['candidate_s']}s candidate "
            f"({timing}). {validation} {costs}\n\n"
            f"Candidate built from `{change['build_sha']}` plus this edit, SHA-256 `{comparison['checksum']}`. "
            "One comparison only; confirm reproducibility before merging.")
    return post("pulls", {"head": branch, "base": target, "draft": True, "title": title, "body": body})["html_url"]
