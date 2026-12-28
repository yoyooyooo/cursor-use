#!/usr/bin/env python3
"""Universal runtime- & binary-size-aware Auto-ROI Cargo test builder and sharder for cursor-use/actions/burst."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import heapq
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import subprocess
import sys
import threading
import time
from typing import Any
import uuid

try:
    import tomllib  # Python 3.11+
except ModuleNotFoundError:  # pragma: no cover
    tomllib = None  # type: ignore[assignment]

STAGED_BINS_REL = Path("target/cursor-burst-test-bins")
MANIFEST_NAME = "manifest.json"
LEDGER_NAME = "cargo-burst-ledger.json"
SLUG_SANITIZE_RE = re.compile(r"[^A-Za-z0-9._-]+")
CANONICAL_SLUG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$")
MAX_EXACT_ARGS_PER_CHUNK = 800
HEAVY_BINARY_BYTES = 64 * 1024 * 1024


def _classify_cargo_kind(raw_kinds: list[str]) -> str:
    kinds = set(raw_kinds)
    if "test" in kinds:
        return "test"
    if "bin" in kinds:
        return "bin"
    if kinds & {"lib", "rlib", "dylib", "proc-macro", "cdylib", "staticlib"}:
        return "lib"
    return sorted(kinds)[0] if kinds else "other"


def _make_slug(crate_rel: str, kind: str, target_name: str) -> str:
    crate_part = "root" if crate_rel in ("", ".") else SLUG_SANITIZE_RE.sub("_", crate_rel.replace("/", "_")).strip("_")
    kind_part = SLUG_SANITIZE_RE.sub("_", kind).strip("_") or "test"
    name_part = SLUG_SANITIZE_RE.sub("_", target_name).strip("_") or "target"
    return f"{crate_part}__{kind_part}__{name_part}"[:120]


def _atomic_write_json(path: Path, payload: dict[str, Any], mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    data = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        os.write(fd, data)
    finally:
        os.close(fd)
    os.replace(tmp, path)


def _read_json_if_valid(path_str: str | Path | None) -> dict[str, Any]:
    if not path_str:
        return {}
    p = Path(path_str)
    try:
        if not p.is_file() or p.is_symlink() or p.stat().st_size > 8 * 1024 * 1024:
            return {}
        doc = json.loads(p.read_text(encoding="utf-8"))
        return doc if isinstance(doc, dict) else {}
    except Exception:
        return {}


def _detect_custom_harness_targets(manifest_dir: Path) -> set[tuple[str, str]]:
    """Return {(kind, target_name)} declared with `harness = false` in Cargo.toml."""
    cargo_toml = manifest_dir / "Cargo.toml"
    if tomllib is None or not cargo_toml.is_file():
        return set()
    try:
        doc = tomllib.loads(cargo_toml.read_text(encoding="utf-8"))
    except Exception:
        return set()
    out: set[tuple[str, str]] = set()
    pkg_name = str((doc.get("package") or {}).get("name") or "")
    lib_cfg = doc.get("lib")
    if isinstance(lib_cfg, dict) and lib_cfg.get("harness") is False:
        lib_name = str(lib_cfg.get("name") or pkg_name.replace("-", "_"))
        if lib_name:
            out.add(("lib", lib_name))
    for section, kind in (("test", "test"), ("bin", "bin")):
        entries = doc.get(section)
        if isinstance(entries, list):
            for entry in entries:
                if isinstance(entry, dict) and entry.get("harness") is False:
                    t_name = str(entry.get("name") or "")
                    if t_name:
                        out.add((kind, t_name))
    return out


def list_rust_binary_tests(exe: Path, extra_args: list[str] | None = None) -> list[str]:
    cmd = [str(exe), "--list", "--format=terse", *(extra_args or [])]
    out = subprocess.check_output(cmd, stdin=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, timeout=30)
    suffix = ": test"
    return [line[: -len(suffix)] for line in out.splitlines() if line.endswith(suffix)]


def _run_cargo_json(
    cmd: list[str],
    cwd: Path,
    env: dict[str, str],
    workspace_root: Path,
) -> tuple[dict[str, Path], dict[str, tuple[Path, Path, str, str, str]]]:
    """Execute a Cargo `--message-format=json` command and return (runtime_bins, test_artifacts)."""
    runtime_bins: dict[str, Path] = {}
    test_artifacts: dict[str, tuple[Path, Path, str, str, str]] = {}
    resolved_root = workspace_root.resolve()

    proc = subprocess.Popen(
        cmd,
        cwd=cwd,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    for raw_line in proc.stdout:
        line = raw_line.strip()
        if not line.startswith("{"):
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        reason = msg.get("reason")
        if reason == "compiler-message":
            rendered = (msg.get("message") or {}).get("rendered")
            if rendered:
                sys.stderr.write(rendered)
                sys.stderr.flush()
            continue
        if reason != "compiler-artifact":
            continue
        exe_raw = msg.get("executable")
        manifest_raw = msg.get("manifest_path")
        if not exe_raw or not manifest_raw:
            continue
        manifest_dir = Path(manifest_raw).resolve().parent
        if not manifest_dir.is_relative_to(resolved_root):
            continue
        rel_posix = PurePosixPath(manifest_dir.relative_to(resolved_root)).as_posix()
        crate_rel = "." if rel_posix in ("", ".") else rel_posix
        exe_path = Path(exe_raw)
        target = msg.get("target") or {}
        target_name = str(target.get("name") or "")
        if not target_name:
            continue
        kind = _classify_cargo_kind(list(target.get("kind") or []))
        is_test = bool((msg.get("profile") or {}).get("test"))
        if not is_test and kind == "bin":
            runtime_bins[target_name] = exe_path
        elif is_test:
            key = f"{crate_rel}/{kind}:{target_name}"
            test_artifacts[key] = (exe_path, manifest_dir, crate_rel, kind, target_name)
    rc = proc.wait()
    if rc != 0:
        raise RuntimeError(f"Cargo command failed (exit {rc}): {' '.join(cmd)}")
    return runtime_bins, test_artifacts


def _stage_binary(src: Path, dst: Path, strip_bin: str | None) -> int:
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists() and not dst.is_symlink() and src.resolve() == dst.resolve():
        return dst.stat().st_size
    tmp = dst.parent / f".{dst.name}.{uuid.uuid4().hex[:8]}.tmp"
    shutil.copy2(src, tmp)
    os.chmod(tmp, 0o755)
    if strip_bin and sys.platform.startswith("linux"):
        subprocess.run(
            [strip_bin, "--strip-unneeded", str(tmp)],
            check=False,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    os.replace(tmp, dst)
    return dst.stat().st_size


def prune_stale_cached_test_executables(
    target_dir: Path,
    live_executables: set[Path],
    runtime_bin_names: set[str],
) -> tuple[int, int]:
    """Garbage-collect superseded hashed test binaries in $CARGO_TARGET_DIR/debug/deps without touching .rlib/.rmeta/.so."""
    deps_dir = target_dir / "debug" / "deps"
    if not deps_dir.is_dir():
        return 0, 0
    live_inodes: set[int] = set()
    for candidate in [*live_executables, *(target_dir / "debug" / b for b in runtime_bin_names)]:
        try:
            if candidate.exists():
                live_inodes.add(candidate.stat().st_ino)
        except OSError:
            continue
    removed_count = 0
    removed_bytes = 0
    for entry in deps_dir.iterdir():
        if "." in entry.name or entry.is_symlink():
            continue
        try:
            st = entry.stat()
            if not os.access(entry, os.X_OK) or st.st_ino in live_inodes:
                continue
            entry.unlink()
            removed_count += 1
            removed_bytes += st.st_size
        except OSError:
            continue
    return removed_count, removed_bytes


def simulate_slot0_makespan(
    keys_subset: set[str],
    meta_by_key: dict[str, dict[str, Any]],
    local_workers: int,
    local_split_min_sec: float,
    local_split_min_tests: int,
    cold_local_split_min_tests: int,
) -> float:
    """Simulate LPT multi-worker execution makespan (seconds) on Slot-0 for a candidate local subset."""
    if not keys_subset:
        return 0.0
    jobs: list[float] = []
    for key in keys_subset:
        m = meta_by_key[key]
        known_sec = m["known_sec"]
        test_count = m["test_count"]
        harness_false = m["harness_false"]
        w = float(known_sec) if known_sec is not None else float(m["cold_weight"])
        can_split = (not harness_false) and (
            (known_sec is not None and w >= local_split_min_sec and test_count >= local_split_min_tests)
            or (known_sec is None and test_count >= cold_local_split_min_tests)
        )
        if can_split:
            half = w / 2.0
            jobs.extend((half, half))
        else:
            jobs.append(w)
    jobs.sort(reverse=True)
    workers = [0.0] * max(1, local_workers)
    heapq.heapify(workers)
    for dur in jobs:
        least = heapq.heappop(workers)
        heapq.heappush(workers, least + dur)
    return max(workers) if workers else 0.0


def plan_auto_roi_promotions(
    meta_by_key: dict[str, dict[str, Any]],
    local_workers: int = 4,
    min_promote_sec: float = 8.0,
    min_net_gain_sec: float = 1.5,
    target_shard_sec: float = 8.0,
    max_shards_per_binary: int = 6,
    initial_stage2_horizon_sec: float = 0.0,
) -> tuple[set[str], list[tuple[str, float, float]]]:
    """Greedily promote binaries off Slot-0 iff end-to-end critical-path reduction exceeds archive transfer cost + margin."""
    local_set: set[str] = set(meta_by_key.keys())
    promoted: list[tuple[str, float, float]] = []
    stage2_horizon = max(0.0, float(initial_stage2_horizon_sec))
    t_shard_goal = max(1.0, float(target_shard_sec))
    max_shards = max(1, int(max_shards_per_binary))

    while True:
        cur_makespan = simulate_slot0_makespan(
            local_set,
            meta_by_key,
            local_workers=local_workers,
            local_split_min_sec=min_promote_sec,
            local_split_min_tests=6,
            cold_local_split_min_tests=16,
        )
        best_key: str | None = None
        best_net_gain = -1e9
        best_delta = 0.0
        best_per_shard = 0.0
        for key in sorted(local_set):
            m = meta_by_key[key]
            known_sec = m["known_sec"]
            if known_sec is None or known_sec < min_promote_sec:
                continue
            test_count = int(m["test_count"])
            if m["harness_false"] or test_count <= 1:
                shard_count = 1
            else:
                shard_count = min(test_count, max_shards, max(1, round(float(known_sec) / t_shard_goal)))
            per_shard_sec = float(known_sec) / shard_count
            stage2_penalty = max(0.0, per_shard_sec - stage2_horizon)
            without_makespan = simulate_slot0_makespan(
                local_set - {key},
                meta_by_key,
                local_workers=local_workers,
                local_split_min_sec=min_promote_sec,
                local_split_min_tests=6,
                cold_local_split_min_tests=16,
            )
            delta = cur_makespan - without_makespan
            net_gain = delta - float(m["transfer_cost_sec"]) - stage2_penalty
            if net_gain > best_net_gain:
                best_net_gain = net_gain
                best_key = key
                best_delta = delta
                best_per_shard = per_shard_sec
        if best_key is not None and best_net_gain >= min_net_gain_sec:
            local_set.remove(best_key)
            promoted.append((best_key, best_delta, best_net_gain))
            stage2_horizon = max(stage2_horizon, best_per_shard)
        else:
            break

    return local_set, promoted


def _load_merged_prior_targets(slot_cache_dir: str, prior_timings_file: str) -> tuple[dict[str, dict[str, Any]], float]:
    """Merge Slot-0 local ledger and runner-forwarded prior timings (cargoTargets + rust-test:* shard observations)."""
    merged: dict[str, dict[str, Any]] = {}

    prior_doc = _read_json_if_valid(prior_timings_file)
    non_rust_max_raw = prior_doc.get("nonRustMaxSec")
    non_rust_max_sec = (
        float(non_rust_max_raw) if isinstance(non_rust_max_raw, (int, float)) and non_rust_max_raw > 0 else 0.0
    )
    prior_targets = prior_doc.get("cargoTargets")
    if isinstance(prior_targets, dict):
        for k, entry in prior_targets.items():
            if isinstance(entry, dict) and isinstance(entry.get("ewmaSlotCostSec"), (int, float)):
                merged[str(k)] = dict(entry)

    if slot_cache_dir:
        slot_doc = _read_json_if_valid(Path(slot_cache_dir) / LEDGER_NAME)
        slot_targets = slot_doc.get("cargoTargets")
        if isinstance(slot_targets, dict):
            for k, entry in slot_targets.items():
                if not isinstance(entry, dict) or not isinstance(entry.get("ewmaSlotCostSec"), (int, float)):
                    continue
                prev = merged.get(str(k))
                if prev is None or str(slot_doc.get("updatedAt", "")) >= str(prior_doc.get("updatedAt", "")):
                    merged[str(k)] = {**(prev or {}), **entry}

    # Fold live cross-VM shard timings (`rust-test:<target_key>` or `rust-test:<target_key>:<i>/<N>`) back into target estimates
    prior_items = prior_doc.get("items")
    if isinstance(prior_items, dict):
        by_target: dict[str, list[float]] = {}
        for raw_item, dur in prior_items.items():
            if not isinstance(raw_item, str) or not raw_item.startswith("rust-test:"):
                continue
            if not isinstance(dur, (int, float)) or dur <= 0:
                continue
            rest = raw_item[len("rust-test:") :]
            m_mod = re.match(r"^(.+):(\d+)/(\d+)$", rest)
            t_key = m_mod.group(1) if m_mod else rest
            by_target.setdefault(t_key, []).append(float(dur))
        for t_key, durs in by_target.items():
            est_wall = max(max(durs), 0.75 * sum(durs))
            cur = merged.get(t_key)
            if cur is None:
                merged[t_key] = {"ewmaSlotCostSec": round(est_wall, 3)}
            else:
                old_sec = float(cur.get("ewmaSlotCostSec") or est_wall)
                blended = 0.35 * est_wall + 0.65 * old_sec
                merged[t_key] = {**cur, "ewmaSlotCostSec": round(max(0.05, blended), 3)}

    return merged, non_rust_max_sec


def _run_exact_chunks(
    exe: Path,
    selected_tests: list[str],
    cwd: Path,
    env: dict[str, str],
    timeout_sec: int,
    capture: bool,
) -> tuple[int, str]:
    outputs: list[str] = []
    for start in range(0, len(selected_tests), MAX_EXACT_ARGS_PER_CHUNK):
        chunk = selected_tests[start : start + MAX_EXACT_ARGS_PER_CHUNK]
        cmd = [str(exe), "--exact", *chunk]
        proc = subprocess.run(
            cmd,
            cwd=cwd,
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=capture,
            text=True,
            timeout=timeout_sec,
        )
        if capture:
            out = "\n".join(p for p in ((proc.stdout or "").strip(), (proc.stderr or "").strip()) if p)
            if out:
                outputs.append(out)
        if proc.returncode != 0:
            return proc.returncode, "\n".join(outputs)
    return 0, "\n".join(outputs)


def ensure_canonical_slot_ws_link(root: Path, slot_slug: str, runtime_bins: list[str] | None = None) -> None:
    """Point /tmp/<slot_slug>-build-slot-<uid>/ws -> root on Linux burst workers so env!('CARGO_MANIFEST_DIR') and env!('CARGO_BIN_EXE_*') resolve."""
    if not slot_slug or not CANONICAL_SLUG_RE.match(slot_slug) or ".." in slot_slug:
        return
    if not sys.platform.startswith("linux"):
        return
    resolved_root = root.resolve()
    if not str(resolved_root).startswith("/tmp/cursor-burst/"):
        return
    import fcntl

    slot_root = Path(f"/tmp/{slot_slug}-build-slot-{os.geteuid()}")
    if slot_root.is_symlink():
        raise RuntimeError(f"Refusing symlinked canonical build slot root: {slot_root}")
    slot_root.mkdir(mode=0o700, exist_ok=True)
    st = slot_root.lstat()
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.geteuid():
        raise RuntimeError(f"Untrusted canonical build slot root ownership/type: {slot_root}")
    os.chmod(slot_root, 0o700)

    lock_path = slot_root / "slot.lock"
    with lock_path.open("a+", encoding="utf-8") as lock_file:
        locked = False
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            try:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                locked = True
                break
            except BlockingIOError:
                time.sleep(0.05)
        ws_link = slot_root / "ws"
        if not locked:
            if ws_link.is_symlink() and os.readlink(ws_link) == str(resolved_root):
                return
            raise RuntimeError(f"Canonical build slot {slot_root} remained locked and ws does not point to {resolved_root}")
        try:
            if not (ws_link.is_symlink() and os.readlink(ws_link) == str(resolved_root)):
                if ws_link.exists() and not ws_link.is_symlink():
                    raise RuntimeError(f"Canonical build slot {ws_link} is an active non-symlink directory")
                tmp_link = slot_root / f".ws-link-{uuid.uuid4().hex[:8]}"
                os.symlink(str(resolved_root), tmp_link)
                os.replace(tmp_link, ws_link)

            # Mirror staged runtime binaries into canonical $CURSOR_BURST_SLOT_CACHE/cargo-target/debug/<bin>
            # so promoted integration tests invoking compile-time env!("CARGO_BIN_EXE_<bin>") resolve fresh executables on peer VMs.
            if runtime_bins:
                cache_root = slot_root / "cache"
                if not cache_root.is_symlink():
                    cache_root.mkdir(mode=0o700, exist_ok=True)
                    os.chmod(cache_root, 0o700)
                    cache_debug = cache_root / "cargo-target" / "debug"
                    cache_debug.mkdir(parents=True, exist_ok=True)
                    for bin_name in runtime_bins:
                        if "/" in bin_name or ".." in bin_name:
                            continue
                        src_bin = resolved_root / "target" / "debug" / bin_name
                        dst_bin = cache_debug / bin_name
                        if src_bin.is_file() and not src_bin.is_symlink() and not dst_bin.is_symlink():
                            need_copy = True
                            if dst_bin.is_file():
                                s_st, d_st = src_bin.stat(), dst_bin.stat()
                                if s_st.st_size == d_st.st_size and int(s_st.st_mtime) == int(d_st.st_mtime):
                                    need_copy = False
                            if need_copy:
                                _stage_binary(src_bin, dst_bin, None)
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def cmd_prepare(args: argparse.Namespace, extra_cargo_args: list[str]) -> int:
    root = Path(args.root).resolve()
    env = dict(os.environ)
    local_workers = max(1, int(args.local_workers or (os.cpu_count() or 4)))
    requested_stage_bins = [b.strip() for b in (args.stage_bins or "").split(",") if b.strip()]

    pkg_flags: list[str] = []
    for p in args.package or []:
        pkg_flags.extend(["-p", p])
    scope_flags = pkg_flags if pkg_flags else ["--workspace"]
    exclude_flags: list[str] = []
    for ex in args.exclude or []:
        exclude_flags.extend(["--exclude", ex])

    common_flags: list[str] = []
    if args.locked:
        common_flags.append("--locked")
    if args.frozen:
        common_flags.append("--frozen")
    if args.offline:
        common_flags.append("--offline")
    if args.all_features:
        common_flags.append("--all-features")
    if args.no_default_features:
        common_flags.append("--no-default-features")
    for feat in args.features or []:
        common_flags.extend(["--features", feat])
    if args.profile:
        common_flags.extend(["--profile", args.profile])
    clean_extra = [a for a in extra_cargo_args if a != "--"]

    compile_started = time.monotonic()
    runtime_bins, test_artifacts = _run_cargo_json(
        [
            "cargo",
            "test",
            *scope_flags,
            *exclude_flags,
            "--bins",
            "--lib",
            "--tests",
            "--no-run",
            *common_flags,
            *clean_extra,
            "--message-format=json",
        ],
        cwd=root,
        env=env,
        workspace_root=root,
    )

    missing_stage_bins = [b for b in requested_stage_bins if b not in runtime_bins]
    if missing_stage_bins:
        bin_flags = [flag for b in missing_stage_bins for flag in ("--bin", b)]
        extra_runtime, _ = _run_cargo_json(
            [
                "cargo",
                "build",
                *scope_flags,
                *exclude_flags,
                *bin_flags,
                *common_flags,
                *clean_extra,
                "--message-format=json",
            ],
            cwd=root,
            env=env,
            workspace_root=root,
        )
        runtime_bins.update(extra_runtime)

    compile_elapsed = time.monotonic() - compile_started
    still_missing = [b for b in requested_stage_bins if b not in runtime_bins]
    if still_missing:
        raise RuntimeError(f"Requested --stage-bins not produced by Cargo build: {still_missing}")

    slot_cache_dir = env.get("CURSOR_BURST_SLOT_CACHE", "").strip()
    prior_timings_file = env.get("CURSOR_BURST_PRIOR_TIMINGS_FILE", "").strip()
    dynamic_shards_file = env.get("CURSOR_BURST_DYNAMIC_SHARDS_FILE", "").strip()
    prior_targets, non_rust_max_sec = _load_merged_prior_targets(slot_cache_dir, prior_timings_file)

    harness_cache: dict[Path, set[tuple[str, str]]] = {}
    for _, manifest_dir, _, _, _ in test_artifacts.values():
        if manifest_dir not in harness_cache:
            harness_cache[manifest_dir] = _detect_custom_harness_targets(manifest_dir)

    # Enumerate test lists & raw sizes in parallel across compiled test executables
    def _inspect_target(item: tuple[str, tuple[Path, Path, str, str, str]]) -> tuple[str, dict[str, Any]]:
        key, (exe_path, manifest_dir, crate_rel, kind, target_name) = item
        raw_bytes = exe_path.stat().st_size
        norm_name = target_name.replace("-", "_")
        custom_set = harness_cache.get(manifest_dir, set())
        harness_false = (kind, target_name) in custom_set or (kind, norm_name) in custom_set
        tests: list[str] = []
        if not harness_false:
            try:
                tests = list_rust_binary_tests(exe_path)
            except Exception:
                # Fall back safely to unsplit whole-binary execution if custom flag parser rejects --list
                harness_false = True
        test_count = 1 if harness_false else len(tests)
        prior_entry = prior_targets.get(key) or {}
        known_sec_raw = prior_entry.get("ewmaSlotCostSec")
        known_sec = float(known_sec_raw) if isinstance(known_sec_raw, (int, float)) and known_sec_raw > 0 else None
        known_stripped = prior_entry.get("strippedBytes")
        est_zstd_bytes = (
            float(known_stripped) * 0.32
            if isinstance(known_stripped, (int, float)) and known_stripped > 0
            else float(raw_bytes) * 0.182
        )
        transfer_cost_sec = 0.6 + (est_zstd_bytes / (1024.0 * 1024.0)) / max(1.0, float(args.effective_bw_mibps))
        cold_weight = 0.25 + min(test_count, 40) * 0.15 + (raw_bytes / (1024.0 * 1024.0)) * 0.03
        return key, {
            "exe_path": exe_path,
            "manifest_dir": manifest_dir,
            "crate_rel": crate_rel,
            "kind": kind,
            "target_name": target_name,
            "raw_bytes": raw_bytes,
            "known_stripped_bytes": int(known_stripped) if isinstance(known_stripped, (int, float)) else None,
            "harness_false": harness_false,
            "tests": tests,
            "test_count": test_count,
            "known_sec": known_sec,
            "transfer_cost_sec": transfer_cost_sec,
            "cold_weight": cold_weight,
        }

    inspected: dict[str, dict[str, Any]] = {}
    if test_artifacts:
        with ThreadPoolExecutor(max_workers=min(8, max(2, local_workers * 2))) as inspect_pool:
            for k, info in inspect_pool.map(_inspect_target, sorted(test_artifacts.items())):
                inspected[k] = info

    empty_keys = {k for k, m in inspected.items() if not m["harness_false"] and m["test_count"] == 0}
    active_meta = {k: m for k, m in inspected.items() if k not in empty_keys}

    local_keys, promoted_list = plan_auto_roi_promotions(
        active_meta,
        local_workers=local_workers,
        min_promote_sec=float(args.min_promote_sec),
        min_net_gain_sec=float(args.min_net_gain_sec),
        target_shard_sec=float(args.target_shard_sec),
        max_shards_per_binary=int(args.max_shards_per_binary),
        initial_stage2_horizon_sec=non_rust_max_sec,
    )

    strip_bin = shutil.which("strip") if sys.platform.startswith("linux") else None
    staged_bytes = 0
    bins_to_stage = set(requested_stage_bins)
    if promoted_list:
        # Stage any workspace runtime binaries compiled alongside tests so CARGO_BIN_EXE_* works on peer VMs
        bins_to_stage.update(runtime_bins.keys())

    staged_runtime_names: list[str] = []
    for bin_name in sorted(bins_to_stage):
        if bin_name in runtime_bins:
            dst_bin = root / "target" / "debug" / bin_name
            staged_bytes += _stage_binary(runtime_bins[bin_name], dst_bin, strip_bin)
            staged_runtime_names.append(bin_name)
            env[f"CARGO_BIN_EXE_{bin_name}"] = str(dst_bin)

    staged_dir = root / STAGED_BINS_REL
    if staged_dir.exists():
        shutil.rmtree(staged_dir)

    manifest_shards: dict[str, dict[str, Any]] = {}
    dynamic_items: list[dict[str, Any]] = []
    observed_stripped_by_key: dict[str, int] = {}

    if promoted_list:
        staged_dir.mkdir(parents=True, exist_ok=True)
        target_shard_sec = max(1.0, float(args.target_shard_sec))
        max_shards = max(1, int(args.max_shards_per_binary))
        for key, delta_sec, net_gain_sec in promoted_list:
            m = active_meta[key]
            slug = _make_slug(m["crate_rel"], m["kind"], m["target_name"])
            s_bytes = _stage_binary(m["exe_path"], staged_dir / slug, strip_bin)
            staged_bytes += s_bytes
            observed_stripped_by_key[key] = s_bytes

            known_sec = float(m["known_sec"] or args.min_promote_sec)
            test_count = int(m["test_count"])
            if m["harness_false"] or test_count <= 1:
                shard_count = 1
            else:
                shard_count = min(test_count, max_shards, max(1, round(known_sec / target_shard_sec)))

            if shard_count <= 1:
                token = f"rust-test:{key}"
                est_sec = round(max(0.5, known_sec), 2)
                manifest_shards[token] = {
                    "slug": slug,
                    "crate_rel": m["crate_rel"],
                    "mode": "all",
                    "idx": 0,
                    "total": 1,
                    "target_key": key,
                }
                dynamic_items.append({"item": token, "estSec": est_sec})
            else:
                per_shard_est = round(max(0.5, known_sec / shard_count), 2)
                for idx in range(shard_count):
                    token = f"rust-test:{key}:{idx}/{shard_count}"
                    manifest_shards[token] = {
                        "slug": slug,
                        "crate_rel": m["crate_rel"],
                        "mode": "mod",
                        "idx": idx,
                        "total": shard_count,
                        "target_key": key,
                    }
                    dynamic_items.append({"item": token, "estSec": per_shard_est})
            print(
                f"[cargo-burst:promote] {key} -> {shard_count} cross-VM shard(s) "
                f"(prior={known_sec:.2f}s, stripped={s_bytes / (1024 * 1024):.2f}MiB, "
                f"slot0_delta={delta_sec:.2f}s, net_gain=+{net_gain_sec:.2f}s)",
                flush=True,
            )

        _atomic_write_json(
            staged_dir / MANIFEST_NAME,
            {
                "version": 1,
                "runtime_bins": staged_runtime_names,
                "shards": manifest_shards,
            },
            mode=0o644,
        )

    cargo_target_env = env.get("CARGO_TARGET_DIR", "").strip()
    pruned_count, pruned_bytes = (0, 0)
    if cargo_target_env:
        live_exes = {p.resolve() for p in runtime_bins.values()} | {
            m["exe_path"].resolve() for m in inspected.values()
        }
        pruned_count, pruned_bytes = prune_stale_cached_test_executables(
            Path(cargo_target_env),
            live_exes,
            set(runtime_bins.keys()),
        )

    # Build LPT-ordered Slot-0 local test invocations
    # Tuple: (sort_weight, target_key, display_label, exe_path, exact_tests_or_none, manifest_dir)
    local_invocations: list[tuple[float, str, str, Path, list[str] | None, Path]] = []
    for key in sorted(local_keys):
        m = active_meta[key]
        known_sec = m["known_sec"]
        w = float(known_sec) if known_sec is not None else float(m["cold_weight"])
        tests: list[str] = m["tests"]
        test_count = int(m["test_count"])
        can_split = (not m["harness_false"]) and (
            (known_sec is not None and w >= float(args.min_promote_sec) and test_count >= 6)
            or (known_sec is None and test_count >= 16)
        )
        if can_split and len(tests) >= 2:
            for idx in range(2):
                part = [t for i, t in enumerate(tests) if i % 2 == idx]
                if part:
                    local_invocations.append(
                        (w / 2.0, key, f"{key}[{idx}/2]", m["exe_path"], part, m["manifest_dir"])
                    )
        else:
            local_invocations.append((w, key, key, m["exe_path"], None, m["manifest_dir"]))

    local_invocations.sort(key=lambda entry: (-entry[0], entry[2]))

    local_started = time.monotonic()
    local_serial_sum = 0.0
    observed_local_sec: dict[str, float] = {}
    failed_invocations: list[tuple[tuple[float, str, str, Path, list[str] | None, Path], int, str]] = []
    timeout_sec = max(10, int(args.timeout_sec))
    heavy_limit = max(1, local_workers - 1) if local_workers >= 3 else local_workers
    heavy_sem = threading.Semaphore(heavy_limit)

    def _exec_local(
        inv: tuple[float, str, str, Path, list[str] | None, Path],
        throttle_heavy: bool = True,
    ) -> tuple[str, str, int, float, str]:
        _, t_key, label, exe_path, exact_part, manifest_dir = inv
        is_heavy_bin = throttle_heavy and int(active_meta[t_key]["raw_bytes"]) >= HEAVY_BINARY_BYTES
        if is_heavy_bin:
            heavy_sem.acquire()
        t0 = time.monotonic()
        try:
            if exact_part is not None:
                rc, combined = _run_exact_chunks(
                    exe_path,
                    exact_part,
                    cwd=manifest_dir,
                    env=env,
                    timeout_sec=timeout_sec,
                    capture=True,
                )
            else:
                proc = subprocess.run(
                    [str(exe_path)],
                    cwd=manifest_dir,
                    env=env,
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=timeout_sec,
                )
                rc = proc.returncode
                combined = "\n".join(p for p in (proc.stdout.strip(), proc.stderr.strip()) if p)
        except subprocess.TimeoutExpired:
            rc = 124
            combined = f"Timed out after {timeout_sec}s"
        finally:
            if is_heavy_bin:
                heavy_sem.release()
        dt = time.monotonic() - t0
        return t_key, label, rc, dt, combined

    if local_invocations:
        with ThreadPoolExecutor(max_workers=local_workers) as pool:
            fut_to_inv = {pool.submit(_exec_local, inv, True): inv for inv in local_invocations}
            for fut in as_completed(list(fut_to_inv.keys())):
                inv = fut_to_inv[fut]
                t_key, label, rc, dt, out = fut.result()
                local_serial_sum += dt
                if rc == 0:
                    observed_local_sec[t_key] = observed_local_sec.get(t_key, 0.0) + dt
                status = "ok" if rc == 0 else f"FAILED(exit={rc})"
                print(f"[cargo-burst:local] {label} {status} ({dt:.2f}s)", flush=True)
                if rc != 0:
                    failed_invocations.append((inv, rc, out))

    failures: list[tuple[str, int, str]] = []
    failed_target_keys: set[str] = set()
    if failed_invocations:
        can_retry_isolated = local_workers > 1 and len(local_invocations) > 1
        for inv, first_rc, first_out in failed_invocations:
            if not can_retry_isolated:
                failures.append((inv[2], first_rc, first_out))
                failed_target_keys.add(inv[1])
                continue
            t_key, label, retry_rc, retry_dt, retry_out = _exec_local(inv, False)
            local_serial_sum += retry_dt
            if retry_rc == 0:
                observed_local_sec[t_key] = observed_local_sec.get(t_key, 0.0) + retry_dt
                print(
                    f"[cargo-burst:retry] {label} passed on isolated retry ({retry_dt:.2f}s) after parallel contention (exit={first_rc})",
                    flush=True,
                )
            else:
                print(
                    f"[cargo-burst:retry] {label} confirmed FAILED(exit={retry_rc}) on isolated retry ({retry_dt:.2f}s)",
                    flush=True,
                )
                failures.append((label, retry_rc, retry_out or first_out))
                failed_target_keys.add(t_key)

    if args.doctests and not failures:
        doc_t0 = time.monotonic()
        doc_proc = subprocess.run(
            ["cargo", "test", *scope_flags, *exclude_flags, "--doc", *common_flags, *clean_extra],
            cwd=root,
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_sec,
        )
        doc_dt = time.monotonic() - doc_t0
        local_serial_sum += doc_dt
        if doc_proc.returncode != 0:
            doc_out = "\n".join(p for p in (doc_proc.stdout.strip(), doc_proc.stderr.strip()) if p)
            failures.append(("doctests", doc_proc.returncode, doc_out))
        print(
            f"[cargo-burst:local] doctests {'ok' if doc_proc.returncode == 0 else 'FAILED'} ({doc_dt:.2f}s)",
            flush=True,
        )

    local_wall = time.monotonic() - local_started
    print(
        f"[cargo-burst:prepare] compile={compile_elapsed:.2f}s "
        f"total_bins={len(inspected)} empty_bins={len(empty_keys)} "
        f"local_units={len(local_invocations)} local_wall={local_wall:.2f}s (serial={local_serial_sum:.2f}s) "
        f"promoted_bins={len(promoted_list)} dynamic_shards={len(dynamic_items)} "
        f"staged_size={staged_bytes / (1024 * 1024):.2f}MiB "
        f"pruned_stale_bins={pruned_count} ({pruned_bytes / (1024 * 1024):.2f}MiB)",
        flush=True,
    )

    # Persist updated EWMA cargoTargets ledger for all passing binaries before exiting (even if another target failed)
    alpha = 0.4
    updated_targets: dict[str, dict[str, Any]] = dict(prior_targets)
    for key, m in active_meta.items():
        if key in failed_target_keys:
            continue
        prev = updated_targets.get(key) or {}
        obs = observed_local_sec.get(key)
        old_ewma = prev.get("ewmaSlotCostSec")
        if obs is not None and obs > 0:
            next_ewma = (
                alpha * obs + (1.0 - alpha) * float(old_ewma)
                if isinstance(old_ewma, (int, float)) and old_ewma > 0
                else obs
            )
        elif isinstance(old_ewma, (int, float)) and old_ewma > 0:
            next_ewma = float(old_ewma)
        else:
            continue
        entry: dict[str, Any] = {
            "ewmaSlotCostSec": round(max(0.05, next_ewma), 3),
            "rawBytes": int(m["raw_bytes"]),
            "testCount": int(m["test_count"]),
        }
        stripped_b = observed_stripped_by_key.get(key) or m["known_stripped_bytes"]
        if isinstance(stripped_b, int) and stripped_b > 0:
            entry["strippedBytes"] = stripped_b
        updated_targets[key] = entry

    now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    if slot_cache_dir and Path(slot_cache_dir).is_dir():
        try:
            _atomic_write_json(
                Path(slot_cache_dir) / LEDGER_NAME,
                {"version": 1, "updatedAt": now_iso, "cargoTargets": updated_targets},
            )
        except OSError as exc:
            print(f"[cargo-burst] warning: failed saving slot ledger: {exc}", file=sys.stderr)

    if failures:
        for label, rc, out in failures:
            print(f"\n=== [cargo-burst:local] FAILURE: {label} (exit {rc}) ===\n{out}", file=sys.stderr, flush=True)
        return failures[0][1] or 1

    if dynamic_shards_file:
        _atomic_write_json(
            Path(dynamic_shards_file),
            {
                "version": 1,
                "updatedAt": now_iso,
                "items": dynamic_items,
                "cargoTargets": updated_targets,
            },
        )

    return 0


def run_single_rust_item(item: str, root: Path, timeout_sec: int = 300) -> int:
    resolved_root = root.resolve()
    manifest_path = resolved_root / STAGED_BINS_REL / MANIFEST_NAME
    if not manifest_path.is_file():
        raise RuntimeError(f"Missing staged Cargo burst manifest for {item}: {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    runtime_bins = list(manifest.get("runtime_bins") or [])
    shards = manifest.get("shards") or {}
    spec = shards.get(item)
    if not isinstance(spec, dict):
        raise RuntimeError(f"Unknown Cargo burst shard item {item!r} (available: {sorted(shards.keys())})")

    canonical_slug = os.environ.get("CURSOR_BURST_CANONICAL_SLUG", "").strip()
    if canonical_slug:
        ensure_canonical_slot_ws_link(resolved_root, canonical_slug, runtime_bins=runtime_bins)

    slug = str(spec.get("slug") or "")
    if not slug or "/" in slug or ".." in slug:
        raise RuntimeError(f"Invalid staged binary slug {slug!r} for {item}")
    exe = (resolved_root / STAGED_BINS_REL / slug).resolve()
    if not exe.is_relative_to((resolved_root / STAGED_BINS_REL).resolve()) or not exe.is_file() or not os.access(exe, os.X_OK):
        raise RuntimeError(f"Missing executable staged Rust test binary for {item}: {exe}")

    crate_rel = str(spec.get("crate_rel") or ".")
    crate_cwd = resolved_root if crate_rel in ("", ".") else (resolved_root / crate_rel).resolve()
    if not crate_cwd.is_relative_to(resolved_root) or not crate_cwd.is_dir():
        raise RuntimeError(f"Invalid crate directory {crate_rel!r} for {item}")

    env = dict(os.environ)
    for bin_name in runtime_bins:
        if isinstance(bin_name, str) and "/" not in bin_name and ".." not in bin_name:
            bin_path = resolved_root / "target" / "debug" / bin_name
            if bin_path.is_file():
                env[f"CARGO_BIN_EXE_{bin_name}"] = str(bin_path)

    mode = str(spec.get("mode") or "all")
    if mode == "all":
        proc = subprocess.run(
            [str(exe)],
            cwd=crate_cwd,
            env=env,
            stdin=subprocess.DEVNULL,
            timeout=timeout_sec,
        )
        return proc.returncode
    if mode == "mod":
        idx = int(spec["idx"])
        total = int(spec["total"])
        all_tests = list_rust_binary_tests(exe)
        if not all_tests:
            raise RuntimeError(f"Zero tests discovered in staged Rust test binary: {exe}")
        selected = [name for i, name in enumerate(all_tests) if i % total == idx]
        if not selected:
            print(f"[cargo-burst] modulo shard {idx}/{total} empty for {len(all_tests)} test(s)", flush=True)
            return 0
        rc, _ = _run_exact_chunks(
            exe,
            selected,
            cwd=crate_cwd,
            env=env,
            timeout_sec=timeout_sec,
            capture=False,
        )
        return rc
    raise RuntimeError(f"Unsupported Cargo burst shard mode {mode!r} for {item}")


def cmd_run_item(args: argparse.Namespace) -> int:
    started = time.monotonic()
    try:
        rc = run_single_rust_item(args.item, Path(args.root), timeout_sec=max(10, int(args.timeout_sec)))
    except subprocess.TimeoutExpired:
        elapsed = time.monotonic() - started
        print(f"=== [cargo-burst] {args.item} TIMED OUT after {elapsed:.2f}s ===", file=sys.stderr, flush=True)
        return 124
    return rc


def cmd_run_file(args: argparse.Namespace) -> int:
    shard_file = Path(args.shard_file)
    if not shard_file.is_file():
        print(f"Missing shard file: {shard_file}", file=sys.stderr)
        return 2
    entries = [line.strip() for line in shard_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    if not entries:
        print("Empty shard file", file=sys.stderr)
        return 2
    root = Path(args.root)
    timeout_sec = max(10, int(args.timeout_sec))
    for item in entries:
        started = time.monotonic()
        print(f"\n=== [cargo-burst] running {item} ===", flush=True)
        try:
            rc = run_single_rust_item(item, root, timeout_sec=timeout_sec)
        except subprocess.TimeoutExpired:
            elapsed = time.monotonic() - started
            print(f"=== [cargo-burst] {item} TIMED OUT after {elapsed:.2f}s ===", file=sys.stderr, flush=True)
            return 124
        elapsed = time.monotonic() - started
        print(f"=== [cargo-burst] {item} exit={rc} ({elapsed:.2f}s) ===", flush=True)
        if rc != 0:
            return rc
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Universal Auto-ROI Cargo test builder and burst sharder")
    sub = parser.add_subparsers(dest="subcmd", required=True)

    p_prep = sub.add_parser("prepare", help="compile workspace tests, run local LPT binaries, and stage net-positive shards")
    p_prep.add_argument("--root", default=".", help="workspace root directory")
    p_prep.add_argument("--stage-bins", default="", help="comma-separated runtime binaries to stage into target/debug/")
    p_prep.add_argument("--local-workers", type=int, default=0, help="parallel Slot-0 worker threads (0 = cpu_count)")
    p_prep.add_argument("--target-shard-sec", type=float, default=8.0, help="target seconds per cross-VM modulo shard")
    p_prep.add_argument("--max-shards-per-binary", type=int, default=6, help="maximum cross-VM shards per promoted binary")
    p_prep.add_argument("--min-promote-sec", type=float, default=8.0, help="minimum binary runtime (s) eligible for cross-VM staging")
    p_prep.add_argument("--min-net-gain-sec", type=float, default=1.5, help="minimum net makespan gain (s) over ELF transfer cost")
    p_prep.add_argument("--effective-bw-mibps", type=float, default=10.0, help="effective compressed archive throughput (MiB/s)")
    p_prep.add_argument("--timeout-sec", type=int, default=240, help="per-invocation local test timeout (s)")
    p_prep.add_argument("--doctests", action="store_true", help="also execute cargo test --doc on Slot-0")
    p_prep.add_argument("--locked", action="store_true", help="forward --locked to cargo")
    p_prep.add_argument("--frozen", action="store_true", help="forward --frozen to cargo")
    p_prep.add_argument("--offline", action="store_true", help="forward --offline to cargo")
    p_prep.add_argument("--all-features", action="store_true", help="forward --all-features to cargo")
    p_prep.add_argument("--no-default-features", action="store_true", help="forward --no-default-features to cargo")
    p_prep.add_argument("--features", action="append", default=[], help="forward --features <list> to cargo")
    p_prep.add_argument("-p", "--package", action="append", default=[], help="restrict cargo to package(s)")
    p_prep.add_argument("--exclude", action="append", default=[], help="exclude package(s) from workspace build")
    p_prep.add_argument("--profile", default="", help="optional cargo profile name")

    p_item = sub.add_parser("run-item", help="execute a single staged rust-test:* shard item")
    p_item.add_argument("item", help="rust-test:* item identifier")
    p_item.add_argument("--root", default=".", help="workspace root directory")
    p_item.add_argument("--timeout-sec", type=int, default=300, help="per-item timeout (s)")

    p_file = sub.add_parser("run-file", help="execute newline-delimited rust-test:* items from BURST_SHARD_FILE")
    p_file.add_argument("shard_file", help="path to BURST_SHARD_FILE")
    p_file.add_argument("--root", default=".", help="workspace root directory")
    p_file.add_argument("--timeout-sec", type=int, default=300, help="per-item timeout (s)")
    return parser


def main(argv: list[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    extra_cargo_args: list[str] = []
    if "--" in raw_argv:
        sep_idx = raw_argv.index("--")
        extra_cargo_args = raw_argv[sep_idx + 1 :]
        raw_argv = raw_argv[:sep_idx]
    parser = build_parser()
    args = parser.parse_args(raw_argv)
    if args.subcmd == "prepare":
        return cmd_prepare(args, extra_cargo_args)
    if args.subcmd == "run-item":
        return cmd_run_item(args)
    if args.subcmd == "run-file":
        return cmd_run_file(args)
    parser.error(f"Unknown subcommand: {args.subcmd}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
