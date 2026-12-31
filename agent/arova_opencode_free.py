"""Per-request routing for the existing OpenCode Free Kanban worker only."""
import logging
import fcntl
import json
import math
import os
import re
import sqlite3
import tempfile
import time
from contextlib import closing
from pathlib import Path

PROFILE = "b05-iceman-worker"
POOL = "opencode:free"
WALL = re.compile(r"\b429\b|rate[ _-]limit|usage limit reached|quota (?:exceeded|exhausted)|insufficient[ _]quota|entitlement is exhausted|billing_hard_limit_reached", re.I)
SHARED = re.compile(r"account|organi[sz]ation|workspace|subscription|billing|shared|insufficient_quota|entitlement|credits|daily free|monthly free", re.I)


_handled_run = None


def has_local_cooldown(run_id):
    return run_id is not None and _handled_run == str(run_id)


def local_limit():
    global _handled_run
    _handled_run = os.getenv("HERMES_KANBAN_RUN_ID")
    return RuntimeError("OpenCode model usage limit reached [local-model-cooldown]")


class ModelLimit(RuntimeError):
    pass


def applies():
    return os.getenv("HERMES_PROFILE") == PROFILE and bool(os.getenv("HERMES_KANBAN_TASK"))


def wall_kind(message):
    # A suggestion to upgrade is not the scope of the preceding rejection.
    detail = str(message).split("This workspace has OpenCode Go:")[0]
    if not WALL.search(detail):
        return None
    return "shared" if SHARED.search(detail) else "model"


def active_pin():
    # Never substitute another SKU for an explicitly pinned contract.
    db = Path(os.environ["HERMES_KANBAN_DB"]).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(db, uri=True, timeout=2)) as conn:
        row = conn.execute("""SELECT model_override FROM tasks WHERE id=? AND
          current_run_id=? AND status='running' AND assignee=? AND claim_lock=?""",
          (os.environ["HERMES_KANBAN_TASK"], int(os.environ["HERMES_KANBAN_RUN_ID"]),
           PROFILE, os.environ["HERMES_KANBAN_CLAIM_LOCK"])).fetchone()
    if row is None:
        raise RuntimeError("OpenCode worker no longer owns this Run")
    return row[0]


def candidates(data, now):
    from hermes_cli.resource_eligibility import eligibility
    decision = eligibility(data, profile=PROFILE, now=now, allow_paid=False)
    if not decision["eligible"] or decision["poolId"] != POOL:
        raise RuntimeError("OpenCode Free not eligible")
    pool, = [p for p in data["pools"] if p["id"] == POOL]
    disabled = pool.get("disabled_skus", {})
    if not isinstance(disabled, (dict, list)) or not isinstance(pool["skus"], list):
        raise RuntimeError("Invalid OpenCode model policy")
    skus = dict.fromkeys(s for s in pool["skus"] if isinstance(s, str)
        and re.fullmatch(r"opencode/[a-z0-9.-]+-free", s) and s not in disabled)
    if not skus:
        raise RuntimeError("No approved free model")
    def until(row):
        if isinstance(row["until"], bool):
            raise RuntimeError("Invalid OpenCode cooldown")
        t = float(row["until"])
        if not math.isfinite(t) or t <= 0:
            raise RuntimeError("Invalid OpenCode cooldown")
        return t
    profiles = data.get("profileQuotaCooldowns", {})
    if PROFILE in profiles and until(profiles[PROFILE]) > now:
        raise RuntimeError("OpenCode profile cooling")
    rows = data.get("skuCooldowns", {})
    return {s: until(rows[s]) if s in rows else 0 for s in skus}


def cool(path, sku, now, reason="ACP model limit"):
    # Use the same lock and file as record_provider_quota_wall.
    with path.with_suffix(path.suffix + ".lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        data = json.loads(path.read_text())
        times = candidates(data, now)
        if sku not in times:
            raise RuntimeError("Rejected model is no longer eligible")
        times[sku] = max(times[sku], now + 1800)
        data.setdefault("skuCooldowns", {})[sku] = {
            "until": times[sku], "scope": "model", "profile": PROFILE,
            "at": now, "reason": reason, "runId": os.getenv("HERMES_KANBAN_RUN_ID")}
        if min(times.values()) > now:
            data.setdefault("profileQuotaCooldowns", {})[PROFILE] = {
                "until": min(times.values()), "scope": "all_models_cooling",
                "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
                "failures": 1, "reason": "All approved free models cooling"}
        with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", delete=False) as out:
            json.dump(data, out, ensure_ascii=False, indent=2)
        os.replace(out.name, path)


def route(request, preferred, timeout, path, pin_reader=active_pin):
    global _handled_run
    _handled_run = None
    deadline = time.monotonic() + timeout
    limited = []
    missing = set()
    tried = set()
    while True:
        pin = pin_reader()
        now = time.time()
        times = candidates(json.loads(path.read_text()), now)
        if pin and pin not in times:
            raise RuntimeError("Explicit model not in approved free list")
        choices = [s for s, t in times.items() if t <= now and s not in tried and (not pin or s == pin)]
        if not choices:
            if missing:
                raise RuntimeError("No available approved OpenCode model")
            raise local_limit()
        sku = preferred if preferred in choices else choices[0]
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("OpenCode request deadline elapsed")
        try:
            result = request(sku, remaining)
            if limited:
                # Request-level evidence only. Never log the prompt, error or response.
                reported = result[2] if isinstance(result, tuple) and len(result) == 3 else None
                logging.getLogger(__name__).warning(
                    "OPENCODE_RETRY_OK run=%s limited=%s requested=%s reported=%s",
                    os.getenv("HERMES_KANBAN_RUN_ID", "unknown"), ",".join(limited), sku,
                    reported if isinstance(reported, str) and reported in times else "unknown")
            return result
        except ModelLimit:
            if pin_reader() != pin:
                raise RuntimeError("Model pin changed")
            cool(path, sku, time.time())
            limited.append(sku)
            tried.add(sku)
            if pin or len(choices) == 1:
                raise local_limit() from None
        except RuntimeError as exc:
            # Only retry an explicit rejection before session/prompt. Never
            # replay an ambiguous request or reinterpret a platform mismatch.
            message = str(exc)
            if (pin or not message.startswith(
                    f"OpenCode ACP model selection failed for requested {sku!r}: ")
                    or not message.endswith(f"Invalid params: model not found: {sku}")):
                raise
            if pin_reader() != pin:
                raise RuntimeError("Model pin changed")
            cool(path, sku, time.time(), reason="ACP model not found")
            missing.add(sku)
            tried.add(sku)
            logging.getLogger(__name__).warning("OPENCODE_MODEL_UNAVAILABLE sku=%s", sku)


CATALOG_REASON = "OPENCODE_CATALOG_MODEL_DELISTED"
FREE_SKU_RE = re.compile(r"^opencode/[a-z0-9.-]+-free$")


def read_catalog(command=None, timeout=30.0):
    """Read the real local OpenCode CLI model directory (read-only, no model call).

    Returns ``(free_skus, catalog_digest)``. A missing, empty or ambiguous
    catalog raises so callers never treat an unknown directory as a delisting.
    Uses a minimal environment (no proxy, credentials or sandbox shims) so the
    Cron/Gateway host environment cannot stall or leak into the catalog read.
    """
    import hashlib
    import subprocess

    if command is None:
        from agent import copilot_acp_client
        command = copilot_acp_client._resolve_command("acp://opencode")
    env = {
        "HOME": os.path.expanduser("~"),
        "PATH": "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin",
        "LANG": os.environ.get("LANG", "en_US.UTF-8"),
        "TMPDIR": os.environ.get("TMPDIR", "/tmp"),
    }
    if os.environ.get("USER"):
        env["USER"] = os.environ["USER"]
    result = subprocess.run([command, "models"], capture_output=True, text=True,
                            timeout=timeout, check=True, env=env)
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    free = frozenset(line for line in lines if FREE_SKU_RE.fullmatch(line))
    if not free:
        raise RuntimeError("OPENCODE_CATALOG_EMPTY")
    digest = hashlib.sha256("\n".join(sorted(lines)).encode("utf-8")).hexdigest()
    return free, digest


def sync_directory(path, *, now=None, catalog_reader=None):
    """Reconcile OpenCode Free active SKUs with the real local CLI directory.

    Writes only to the existing resource ledger under the same advisory lock
    as :func:`cool` and ``record_provider_quota_wall``. An active free SKU
    absent from the real catalog is isolated by an exact ``disabled_skus``
    entry; a previously catalog-delisted SKU that reappears is restored by
    removing only its own catalog-delisted entry. Owner-retired SKUs, new
    catalog entries, pool status, cooldowns and entitlement facts are never
    changed here. A missing/unreadable catalog fails closed with zero writes.
    """
    import datetime

    current = time.time() if now is None else float(now)
    free, digest = (catalog_reader or read_catalog)()
    if not free:
        raise RuntimeError("OPENCODE_CATALOG_EMPTY")
    observed_at = datetime.datetime.fromtimestamp(
        current, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    path = Path(path)
    summary = {"changed": False, "delisted": [], "restored": [],
               "catalogDigest": digest, "observedAt": observed_at,
               "source": "opencode-cli-models"}
    with path.with_suffix(path.suffix + ".lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        data = json.loads(path.read_text())
        matches = [p for p in data.get("pools", []) if p.get("id") == POOL]
        if len(matches) != 1:
            raise RuntimeError("OpenCode Free pool not uniquely declared")
        pool = matches[0]
        active = pool.get("skus")
        disabled = pool.get("disabled_skus")
        if not isinstance(active, list) or not isinstance(disabled, dict):
            raise RuntimeError("Invalid OpenCode model policy")
        for sku in dict.fromkeys(active):
            if not isinstance(sku, str) or not FREE_SKU_RE.fullmatch(sku):
                continue
            if sku not in free and (
                    not isinstance(disabled.get(sku), dict)
                    or disabled[sku].get("reason") != CATALOG_REASON):
                disabled[sku] = {
                    "status": "red", "scope": "BUILD_REPAIR",
                    "reason": CATALOG_REASON,
                    "source": "opencode-cli-models",
                    "catalog_digest": digest,
                    "observed_at": observed_at,
                }
                summary["delisted"].append(sku)
        for sku, row in list(disabled.items()):
            if (isinstance(row, dict) and row.get("reason") == CATALOG_REASON
                    and sku in free and sku in active):
                disabled.pop(sku, None)
                summary["restored"].append(sku)
        if not summary["delisted"] and not summary["restored"]:
            return summary
        summary["changed"] = True
        with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", delete=False) as out:
            json.dump(data, out, ensure_ascii=False, indent=2)
            out.write("\n")
        os.replace(out.name, path)
    return summary


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="OpenCode Free dynamic directory sync")
    parser.add_argument("--sync-directory", action="store_true")
    parser.add_argument("--ledger", default=None)
    args = parser.parse_args()
    if not args.sync_directory:
        parser.error("--sync-directory is required")
    target = Path(args.ledger) if args.ledger else Path(
        os.environ.get("AROVA_B05_RESOURCE_LEDGER")
        or Path.home() / ".hermes/kanban/resource-state.json")
    result = sync_directory(target)
    print("OPENCODE_DIRECTORY_SYNC " + json.dumps(result, ensure_ascii=False, sort_keys=True))



# ── Unified supply-cron route (#349/#851, pluggable resource socket) ───────
# Selection, eligibility, lifecycle, cooldowns and model candidates all come
# from the ONE Owner resource ledger via hermes_cli.resource_eligibility.
# No provider/model/vendor identifier is hardcoded here; adding or removing
# an eligible pool/SKU in the ledger requires no code change.

_SUPPLY_JOB_ID = "63412bffaf4e"
_SUPPLY_JOB_NAME = "b05-rolling-order-supply"
_SUPPLY_JOB_SCRIPT = "b05-supply-with-autonomous.sh"


def _is_supply_cron_job(job, runtime, cfg):
    if (job.get("id") != _SUPPLY_JOB_ID
            or job.get("name") != _SUPPLY_JOB_NAME
            or job.get("script") != _SUPPLY_JOB_SCRIPT
            or any(job.get(k) for k in ("provider", "base_url", "model"))
            or (cfg or {}).get("provider_routing")
            or (cfg or {}).get("fallback_providers")
            or (cfg or {}).get("fallback_model")):
        return False
    try:
        from hermes_cli import managed_scope
        if managed_scope.load_managed_config() or managed_scope.load_managed_env():
            return False
    except Exception:
        return False
    return True


def _supply_primary_walled(job, now=None):
    """True when the supply job's last primary attempt hit a wall."""
    error = str((job or {}).get("last_error") or "").lower()
    if not error:
        return False
    return any(marker in error for marker in (
        "usage limit reached",
        "quota",
        "rate limit",
        "rate_limit",
        "frequency limit",
        "too many requests",
        "429",
        "authentication required",
        "provider authentication required",
        "not available in your country",
        "model not found",
        "no eligible",
    ))


def select_eligible_model(path, *, now=None):
    """Select the first eligible model from the ONE ledger (no cron sort)."""
    from hermes_cli.resource_eligibility import (
        pool_profiles_ordered,
        resolve_profile_route,
    )

    now = time.time() if now is None else now
    data = json.loads(Path(path).read_text())
    pools = data.get("pools") if isinstance(data, dict) else None
    if not isinstance(pools, list) or not pools:
        raise RuntimeError("B05_RESOURCE_LEDGER_UNTRUSTED")
    ineligible_reasons = []
    for pool in pools:
        if not isinstance(pool, dict):
            continue
        for profile in pool_profiles_ordered(pool):
            route = resolve_profile_route(profile, ledger=data, now=now)
            if route.get("eligible"):
                return route.get("model")
            ineligible_reasons.append(route.get("reason"))
    if ineligible_reasons and all(
        reason in {"ALL_SKUS_COOLING", "NO_ELIGIBLE_SKU", "PROFILE_COOLING"}
        for reason in ineligible_reasons
    ):
        return None
    raise RuntimeError(
        "No eligible free model: " + str(ineligible_reasons[0] if ineligible_reasons else "RESOURCE_UNKNOWN")
    )


def _make_managed_acp_agent(agent_type, route, path):
    from agent.copilot_acp_client import CopilotACPClient

    class SupplyClient(CopilotACPClient):
        def _run_prompt(self, prompt_text, *, timeout_seconds, model=None, free_worker=False):
            send = super()._run_prompt
            from hermes_cli.resource_eligibility import (
                classify_resource_failure,
                record_resource_failure,
                resolve_profile_route,
            )

            profile = route["profile"]
            deadline = time.monotonic() + max(1.0, float(timeout_seconds))
            tried = set()
            with tempfile.TemporaryDirectory(prefix="b05-plan-") as root:
                config = Path(root) / ".opencode"
                config.mkdir(mode=0o700)
                (config / "opencode.json").write_text('{"permission":"deny"}')
                self._acp_cwd = root
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("Managed supply route deadline elapsed")
                    current = resolve_profile_route(profile, path=Path(path), now=time.time())
                    if not current.get("eligible"):
                        raise RuntimeError(
                            "No eligible supply resource: "
                            + str(current.get("reason") or "UNKNOWN")
                        )
                    choices = [
                        sku for sku in (current.get("models") or [])
                        if isinstance(sku, str) and sku not in tried
                    ]
                    if not choices:
                        raise RuntimeError("No available approved model for supply")
                    sku = model if model in choices else current["model"]
                    try:
                        return send(prompt_text, timeout_seconds=remaining,
                                    model=sku, free_worker=True)
                    except Exception as exc:
                        kind = classify_resource_failure(str(exc))
                        if kind is None and type(exc).__name__ == "ModelLimit":
                            kind = "model_quota"
                        if kind == "provider_auth":
                            record_resource_failure(
                                profile, pool_id=current.get("poolId"),
                                scope="profile", reason="provider authentication required",
                                detail=str(exc), path=Path(path),
                            )
                            raise RuntimeError(f"provider authentication required: {exc}") from exc
                        if kind in {"model_unavailable", "model_quota"}:
                            record_resource_failure(
                                profile, model=sku, pool_id=current.get("poolId"),
                                scope="model", reason=kind, detail=str(exc),
                                path=Path(path),
                            )
                            tried.add(sku)
                            continue
                        raise

    class SupplyAgent(agent_type):
        def _create_openai_client(self, client_kwargs, *, reason, shared):
            if str(client_kwargs.get("base_url", "")).rstrip("/") != str(route["baseUrl"]).rstrip("/"):
                raise RuntimeError("Supply client must stay on the selected resource endpoint")
            return SupplyClient(**client_kwargs)

    return SupplyAgent


def _make_managed_http_agent(agent_type, route, path, key):
    url = str(route["baseUrl"]).rstrip("/")
    profile = route["profile"]

    def check(request):
        from hermes_cli.resource_eligibility import resolve_profile_route
        current = resolve_profile_route(profile, path=Path(path), now=time.time())
        if (not current.get("eligible")
                or str(request.url) != url + "/chat/completions"
                or request.method != "POST"
                or json.loads(request.content).get("model") not in (current.get("models") or [])):
            raise RuntimeError("Managed supply resource unavailable")

    def observe(response):
        if response.status_code == 429:
            from hermes_cli.resource_eligibility import record_resource_failure
            record_resource_failure(
                profile, pool_id=route.get("poolId"), scope="profile",
                reason="429", detail="HTTP 429 free planning",
                cooldown_seconds=1800, path=Path(path),
            )

    class CampaignAgent(agent_type):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self._api_max_retries = 1

        def _try_recover_primary_transport(self, api_error, **kwargs):
            if getattr(api_error, "status_code", None) == 429:
                return False
            return super()._try_recover_primary_transport(api_error, **kwargs)

        def _create_openai_client(self, client_kwargs, *, reason, shared):
            import httpx
            from openai import OpenAI
            if str(client_kwargs.get("base_url", "")).rstrip("/") != url:
                raise RuntimeError("Unexpected supply endpoint")
            transport = httpx.Client(
                event_hooks={"request": [check], "response": [observe]},
                follow_redirects=False, timeout=120, trust_env=False,
            )
            return OpenAI(api_key=key, base_url=url, http_client=transport, max_retries=0)

    return CampaignAgent


def cron_supply_runtime(*, job, runtime, cfg, resolve_runtime_provider, agent_type, now=None):
    """Unified resource route entry for the B05 supply cron.

    Returns (agent_type, runtime, model) or None when the job is not the
    managed supply job / not in a walled state. Raises RuntimeError when
    applicable but no eligible resource exists (safe wait; no blind wake and
    no unauthorized fallback).
    """
    if not _is_supply_cron_job(job, runtime, cfg):
        return None
    retry_at = job.get("b05_go_retry_at")
    clock = time.time() if now is None else now
    waiting = (str(runtime.get("provider") or "").lower() == "opencode-go"
               and type(retry_at) in (float,int) and clock < retry_at <= clock + 86400)
    if not waiting and not _supply_primary_walled(job, now=now):
        return None
    from hermes_cli.kanban_db import _ledger_path, _read_keychain_secret
    from hermes_cli.resource_eligibility import select_work_route

    path = Path(_ledger_path())
    excluded = set()
    last_reason = "RESOURCE_UNKNOWN"
    for _ in range(16):
        route = select_work_route(
            path=path, now=now, allow_paid=False, exclude_profiles=excluded,
        )
        if not route.get("eligible"):
            raise RuntimeError(
                "No eligible supply resource: "
                + str(route.get("reason") or last_reason)
            )
        provider = str(route.get("provider") or "").strip()
        base_url = str(route.get("baseUrl") or "").strip()
        model = route.get("model")
        if base_url.startswith("acp://"):
            requested = provider if provider.endswith("-acp") else (
                f"{provider}-acp" if provider else provider
            )
            try:
                resolved = resolve_runtime_provider(requested=requested)
            except Exception as exc:
                raise RuntimeError("Supply runtime provider resolution failed") from exc
            if (
                not isinstance(resolved, dict)
                or str(resolved.get("provider") or "").strip().lower()
                not in {str(requested).lower(), provider.lower()}
                or str(resolved.get("base_url") or "").rstrip("/") != base_url.rstrip("/")
            ):
                raise RuntimeError("Unexpected supply provider")
            return (
                _make_managed_acp_agent(agent_type, route, path),
                resolved,
                model,
            )
        if base_url.startswith("http://") or base_url.startswith("https://"):
            key = None
            credential_source = str(route.get("credentialSource") or "").upper()
            credential_env = str(route.get("credentialEnv") or "").strip()
            credential_id = str(route.get("credentialId") or credential_env).strip()
            if credential_source == "MACOS_KEYCHAIN" and credential_id:
                try:
                    key = _read_keychain_secret(
                        str(route.get("keychainService") or "com.hermes.design-workbench"),
                        credential_id,
                    )
                except Exception:
                    key = None
            elif credential_env:
                key = os.environ.get(credential_env)
            if not key:
                excluded.add(route.get("profile"))
                last_reason = "CREDENTIAL_UNAVAILABLE"
                continue
            return (
                _make_managed_http_agent(agent_type, route, path, key),
                {
                    "provider": "custom",
                    "base_url": base_url,
                    "api_key": key,
                    "api_mode": "chat_completions",
                },
                model,
            )
        excluded.add(route.get("profile"))
        last_reason = "UNSUPPORTED_PROTOCOL"
    raise RuntimeError("No eligible supply resource: " + last_reason)
