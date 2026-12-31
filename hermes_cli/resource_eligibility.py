"""One authoritative model-resource eligibility decision (AROVA #349/#851).

The Owner resource ledger (``<kanban-home>/kanban/resource-state.json``) is
already the single source of truth for which model pools may take work: the
native dispatcher and the Gateway capacity reader both read it.  This module
adds the missing shared decision layer on top of that same ledger so the
dispatcher, the B0.5 Profile Worker and AROVA-managed direct CLI/ACP model
calls cannot disagree about whether a resource is eligible.

It deliberately creates no second resource pool, registry, credential store,
HTTP stack or lifecycle database.  Lifecycle facts (ACTIVE/DRAINED/DETACHED)
are ordinary fields on the existing ledger pool records, written by the thin
``hermes kanban resources`` command in :mod:`hermes_cli.kanban`.
"""

from __future__ import annotations

import json
import math
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

LIFECYCLE_STATES = ("ACTIVE", "DRAINED", "DETACHED")

ELIGIBILITY_REASONS = (
    "ELIGIBLE",
    "RESOURCE_UNKNOWN",
    "LEDGER_UNTRUSTED",
    "RESOURCE_DETACHED",
    "RESOURCE_DRAINED",
    "LIFECYCLE_UNKNOWN",
    "POOL_NOT_GREEN",
    "POOL_COOLING",
    "ENTITLEMENT_EXPIRED",
    "ENTITLEMENT_INVALID",
    "NO_CAPACITY",
    "PAID_FALLBACK_NOT_AUTHORIZED",
    "PROFILE_COOLING",
    "ALL_SKUS_COOLING",
    "NO_ELIGIBLE_SKU",
    "PROVIDER_AUTH_REQUIRED",
)

# A lane that still spends money per call needs an explicit authorization.
_FREE_LANES = frozenset({
    "FREE_ONLY", "FREE", "PROMO_FREE", "INCLUDED_QUOTA", "SUBSCRIPTION",
    "LIMITED_FREE_CAMPAIGN",
})

FUTURE_SKEW_SECONDS = 60


class ResourceNotEligible(RuntimeError):
    """A typed, fail-closed rejection carrying the decision snapshot."""

    def __init__(self, snapshot: dict):
        self.reason = snapshot.get("reason")
        self.eligibility = snapshot
        super().__init__(f"B05_RESOURCE_NOT_ELIGIBLE:{self.reason}")


def ledger_path() -> Path:
    """The one ledger path; explicit launch configuration may override it."""
    configured = os.environ.get("AROVA_B05_RESOURCE_LEDGER")
    if configured is not None:
        if not configured.strip() or "\n" in configured:
            raise ValueError("B05_RESOURCE_LEDGER_PATH_INVALID")
        return Path(configured)
    return Path(os.path.expanduser("~/.hermes/kanban/resource-state.json"))


def read_ledger(path: Optional[os.PathLike | str] = None) -> dict:
    """Read the ledger JSON. Missing/corrupt data is UNKNOWN, never allowed."""
    target = Path(path) if path is not None else ledger_path()
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001 - every failure is fail-closed
        raise ValueError("B05_RESOURCE_LEDGER_UNTRUSTED") from exc
    if not isinstance(data, dict):
        raise ValueError("B05_RESOURCE_LEDGER_UNTRUSTED")
    return data


def _parse_timestamp(value: Any) -> Optional[float]:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.timestamp()


def pool_resource_ids(pool: dict) -> set[str]:
    ids: set[str] = set()
    for key in ("resource_id", "resourceId"):
        value = pool.get(key)
        if isinstance(value, str) and value.strip():
            ids.add(value.strip())
    for key in ("resource_ids", "resourceIds"):
        value = pool.get(key)
        if isinstance(value, list):
            for item in value:
                if isinstance(item, str) and item.strip():
                    ids.add(item.strip())
    return ids


def pool_profiles(pool: dict) -> set[str]:
    """Profile names bound to a pool, accepting both ledger spellings.

    The canonical field is the ``profiles`` list, but older writers (and the
    B05 descriptor registration path) stored the singular ``profile``. Both are
    read as a union so an existing record is never silently unselectable, and a
    malformed ``profiles`` value still contributes nothing (fail closed).
    """
    names: set[str] = set()
    value = pool.get("profiles")
    if isinstance(value, list):
        names |= {item.strip() for item in value if isinstance(item, str) and item.strip()}
    single = pool.get("profile")
    if isinstance(single, str) and single.strip():
        names.add(single.strip())
    return names


def pool_quota_identity(pool: dict) -> Optional[str]:
    for key in ("quota_pool_id", "quotaPoolId", "account_id", "account"):
        value = pool.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    pool_id = pool.get("id")
    if isinstance(pool_id, str) and pool_id.strip():
        return f"id:{pool_id.strip()}"
    return None


def pool_lifecycle_state(pool: dict) -> str:
    """Lifecycle state of one ledger pool; absent means ACTIVE.

    Unknown values fail closed rather than being read as active.
    """
    raw = pool.get("lifecycle")
    if raw is None:
        return "ACTIVE"
    value = raw if isinstance(raw, str) else (raw.get("state") if isinstance(raw, dict) else None)
    if not isinstance(value, str):
        return "UNKNOWN"
    state = value.strip().upper()
    return state if state in LIFECYCLE_STATES else "UNKNOWN"


def pool_billing_lane(pool: dict) -> Optional[str]:
    """Explicit billing/entitlement lane of a pool, or None when unstated."""
    for key in ("billing_lane", "billingLane", "entitlement_kind", "entitlementKind"):
        value = pool.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip().upper()
    if pool.get("paid") is True:
        return "PAID"
    return None


def _cooldown_ms(pool: dict) -> Optional[float]:
    if "cooldown_until" not in pool or pool.get("cooldown_until") is None:
        return None
    raw = pool.get("cooldown_until")
    if isinstance(raw, bool):
        return math.nan
    try:
        value = float(raw)
    except (TypeError, ValueError, OverflowError):
        return math.nan
    return value * 1000.0 if math.isfinite(value) else math.nan


def _entitlement_expiry_ms(pool: dict) -> Optional[float]:
    if "verifiedEntitlementUntilMs" not in pool or pool.get("verifiedEntitlementUntilMs") is None:
        return None
    raw = pool.get("verifiedEntitlementUntilMs")
    if isinstance(raw, bool):
        return math.nan
    if isinstance(raw, str):
        parsed = _parse_timestamp(raw)
        return math.nan if parsed is None else parsed * 1000.0
    try:
        value = float(raw)
    except (TypeError, ValueError, OverflowError):
        return math.nan
    if not math.isfinite(value):
        return math.nan
    return value * 1000.0 if abs(value) < 1e11 else value


def pool_fact_reason(pool: dict, now: Optional[float] = None) -> Optional[str]:
    """Why a pool's own facts make it unusable, or None when they are valid.

    Lifecycle-independent so attach/restore can validate entitlement before
    reactivating a pool. The same helpers are used by :func:`eligibility`, so
    there is exactly one expiry/cooldown/capacity rule set.
    """
    current = time.time() if now is None else float(now)
    status = str(pool.get("status") or "").strip().lower()
    if status != "green":
        return "POOL_NOT_GREEN"
    cooldown = _cooldown_ms(pool)
    if cooldown is not None and math.isnan(cooldown):
        return "LEDGER_UNTRUSTED"
    if cooldown is not None and cooldown > current * 1000.0:
        return "POOL_COOLING"
    expiry = _entitlement_expiry_ms(pool)
    if expiry is not None and math.isnan(expiry):
        return "ENTITLEMENT_INVALID"
    if expiry is not None and current * 1000.0 >= expiry:
        return "ENTITLEMENT_EXPIRED"
    # Free campaign / preauthorized free window on any provider is part of
    # the same ledger fact. An expired window is an affirmative no-service
    # fact; a malformed timestamp fails closed instead of granting capacity.
    window = pool.get("free_window_ends_at")
    if isinstance(window, str) and window.strip():
        parsed_window = _parse_timestamp(window)
        if parsed_window is None:
            return "ENTITLEMENT_INVALID"
        if current >= parsed_window:
            return "ENTITLEMENT_EXPIRED"
    raw_concurrency = pool.get("concurrency")
    if isinstance(raw_concurrency, bool):
        concurrency = 0.0
    else:
        try:
            concurrency = float(raw_concurrency or 0)
        except (TypeError, ValueError, OverflowError):
            concurrency = 0.0
    if not math.isfinite(concurrency) or concurrency <= 0:
        return "NO_CAPACITY"
    return None


def _active_until_map(rows: Any, now: float) -> set[str]:
    """Names whose ``{until, ...}`` row is active or malformed (fail closed)."""
    active: set[str] = set()
    if not isinstance(rows, dict):
        return active
    for name, row in rows.items():
        if not isinstance(name, str) or not name.strip():
            continue
        if not isinstance(row, dict):
            active.add(name.strip())
            continue
        raw = row.get("until")
        if raw in (None, "") or isinstance(raw, bool):
            active.add(name.strip())
            continue
        try:
            until = float(raw)
        except (TypeError, ValueError, OverflowError):
            active.add(name.strip())
            continue
        if not math.isfinite(until) or until > now:
            active.add(name.strip())
    return active


def active_profile_cooldowns(ledger: Any, now: Optional[float] = None) -> set[str]:
    current = time.time() if now is None else float(now)
    if not isinstance(ledger, dict):
        return set()
    return _active_until_map(ledger.get("profileQuotaCooldowns"), current)


def active_sku_cooldowns(ledger: Any, now: Optional[float] = None) -> set[str]:
    current = time.time() if now is None else float(now)
    if not isinstance(ledger, dict):
        return set()
    return _active_until_map(ledger.get("skuCooldowns"), current)


def declared_pool_skus(pool: dict) -> list[str]:
    """Active declared SKUs for a pool, minus disabled/retired guards.

    The Owner ledger is the dynamic catalog: adding or removing an entry here
    changes the candidate set without any code edit. No provider-specific
    model-name pattern is required.
    """
    raw = pool.get("skus")
    if not isinstance(raw, list):
        return []
    disabled = pool.get("disabled_skus")
    if isinstance(disabled, dict):
        disabled_names = {str(key) for key in disabled.keys()}
    elif isinstance(disabled, list):
        disabled_names = {str(key) for key in disabled}
    else:
        disabled_names = set()
    out: list[str] = []
    for sku in raw:
        if not isinstance(sku, str) or not sku.strip():
            continue
        name = sku.strip()
        if name in disabled_names or name in out:
            continue
        out.append(name)
    return out


def usable_pool_skus(ledger: Any, pool: dict, now: Optional[float] = None) -> list[str]:
    if not isinstance(pool, dict):
        return []
    skus = declared_pool_skus(pool)
    if not skus:
        return []
    cooled = active_sku_cooldowns(ledger, now)
    return [sku for sku in skus if sku not in cooled]


def pool_route_models(pool: dict, ledger: Any, now: Optional[float] = None) -> list[str]:
    """Usable SKUs in Owner preference order (preferred, candidate, rest)."""
    usable = usable_pool_skus(ledger, pool, now)
    if not usable:
        return []
    ordered: list[str] = []
    for key in ("preferred_skus", "candidate_skus"):
        value = pool.get(key)
        if isinstance(value, list):
            for sku in value:
                if isinstance(sku, str) and sku in usable and sku not in ordered:
                    ordered.append(sku)
    for sku in usable:
        if sku not in ordered:
            ordered.append(sku)
    return ordered


def classify_resource_failure(message: Any) -> Optional[str]:
    """Classify one provider/ACP failure into a qualification scope.

    ``provider_auth`` is an account/seat fact (cool the profile); ``model_*``
    is a per-candidate fact (cool one SKU and move to the next eligible one).
    ``None`` means the failure is not a known resource-qualification wall;
    callers must keep their existing fail-closed behaviour.
    """
    text = str(message or "").lower()
    if not text:
        return None
    if any(token in text for token in (
        "provider authentication required",
        "authentication required",
        "authentication failed",
        "invalid api key",
        "api key rejected",
        "401 unauthorized",
        "unauthorized",
    )):
        return "provider_auth"
    if any(token in text for token in (
        "not available in your country",
        "model not found",
        "model is not available",
        "model not available",
        "invalid params: model not found",
        "no such model",
    )):
        return "model_unavailable"
    if any(token in text for token in (
        "free usage limit reached",
        "usage limit reached",
        "quota exceeded",
        "quota exhausted",
        "insufficient quota",
        "entitlement is exhausted",
        "rate limit",
        "rate_limit",
        "frequency limit",
        "too many requests",
        "429",
    )):
        return "model_quota"
    return None


def _iso_or_now(now: float) -> str:
    return datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def is_concurrency_wall_failure(reason: Any, detail: Any = "") -> bool:
    """True when a recorded resource failure is a rate/quota wall signal.

    Used only to feed the elastic concurrency controller's shrink path
    (Owner 2026-12-31); provider-authentication walls are not concurrency
    evidence and must not shrink the observed limit.
    """
    text = f"{reason or ''} {detail or ''}".strip().lower()
    if not text:
        return False
    if "authentication" in text or "provider_auth" in text:
        return False
    return any(
        token in text
        for token in (
            "429",
            "rate limit",
            "rate_limit",
            "frequency limit",
            "too many requests",
            "model_quota",
            "quota",
            "\u9650\u6d41",
            "\u9891\u7387",
        )
    )


def _propagate_shared_bucket_cooldown(
    ledger: dict,
    cooldowns: dict,
    profile: str,
    *,
    now: float,
    effective: int,
    reason: str,
    detail: str,
) -> None:
    """Cool sibling L1 profiles of the same shared quota bucket.

    Mirrors the wall onto every profile in the same L1 quotaPoolId group so
    the cooldown protects the account bucket, not only the one worker that
    happened to surface the 429. Single-member and L2/L3 groups are untouched.
    """
    try:
        from hermes_cli import kanban_db as _kb

        siblings = _kb._b05_shared_group_sibling_profiles(ledger, profile)
    except Exception:
        return
    if not siblings:
        return
    stamp = _iso_or_now(now)
    text = " ".join(str(detail or "").split())[:500]
    for sibling in siblings:
        existing = cooldowns.get(sibling)
        until_ts = now + effective
        if isinstance(existing, dict):
            old = existing.get("until")
            if isinstance(old, (int, float)) and not isinstance(old, bool):
                until_ts = max(float(old), until_ts)
        cooldowns[sibling] = {
            "until": until_ts,
            "cooldown_seconds": effective,
            "at": stamp,
            "failures": 1,
            "reason": "shared quota/entitlement wall",
            "detail": text,
            "shared_account_wall_from": profile,
        }


def record_resource_failure(
    profile: str,
    *,
    model: Optional[str] = None,
    pool_id: Optional[str] = None,
    scope: str = "model",
    reason: str = "",
    detail: str = "",
    cooldown_seconds: int = 1800,
    path: Optional[os.PathLike | str] = None,
    now: Optional[float] = None,
) -> bool:
    """Record a real execution-qualification failure in the ONE ledger.

    Uses the same advisory lock and atomic replace as the other ledger
    writers. ``model`` scope cools one SKU; once every active SKU of the
    pool's profiles is cooling, the affected profile gets a profile
    cooldown too so lights/capacity/dispatch agree. ``profile`` scope cools
    the whole seat (e.g. provider authentication required). Owner-set pool
    ``status`` and lifecycle are never overwritten.
    """
    import fcntl
    import tempfile

    profile = (profile or "").strip()
    if not profile:
        return False
    now = time.time() if now is None else float(now)
    target = Path(path) if path is not None else ledger_path()
    lock_path = target.with_suffix(target.suffix + ".lock")
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        with open(lock_path, "a+", encoding="utf-8") as lockf:
            try:
                fcntl.flock(lockf.fileno(), fcntl.LOCK_EX)
            except (ImportError, OSError):
                pass
            try:
                ledger = json.loads(target.read_text(encoding="utf-8"))
            except (OSError, ValueError, TypeError):
                return False
            if not isinstance(ledger, dict):
                return False
            cooldowns = ledger.get("profileQuotaCooldowns")
            if not isinstance(cooldowns, dict):
                cooldowns = {}
            prior = cooldowns.get(profile)
            failures = 1
            if isinstance(prior, dict):
                try:
                    failures = int(prior.get("failures") or 0) + 1
                except (TypeError, ValueError):
                    failures = 1
            base = max(60, int(cooldown_seconds))
            effective = base if failures <= 1 else min(base * 2, 3600)
            changed = False
            if scope == "profile":
                cooldowns[profile] = {
                    "until": now + effective,
                    "cooldown_seconds": effective,
                    "at": _iso_or_now(now),
                    "failures": failures,
                    "reason": reason or "provider qualification wall",
                    "detail": " ".join(str(detail or "").split())[:500],
                }
                _propagate_shared_bucket_cooldown(
                    ledger, cooldowns, profile,
                    now=now, effective=effective,
                    reason=reason, detail=detail,
                )
                ledger["profileQuotaCooldowns"] = cooldowns
                changed = True
            elif scope == "model":
                if not model:
                    return False
                sku_rows = ledger.get("skuCooldowns")
                if not isinstance(sku_rows, dict):
                    sku_rows = {}
                sku_rows[model] = {
                    "until": now + effective,
                    "scope": "model",
                    "profile": profile,
                    "pool": pool_id,
                    "at": _iso_or_now(now),
                    "failures": failures,
                    "reason": reason or "model qualification wall",
                    "detail": " ".join(str(detail or "").split())[:500],
                }
                ledger["skuCooldowns"] = sku_rows
                changed = True
                # If no declared SKU remains usable for any pool bound to this
                # profile, the seat is effectively cooling too. This is what
                # makes a green pool with zero usable models report RED/0.
                pools = ledger.get("pools")
                still_usable = False
                if isinstance(pools, list):
                    for pool in pools:
                        if not isinstance(pool, dict):
                            continue
                        if profile not in pool_profiles(pool):
                            continue
                        active = declared_pool_skus(pool)
                        if active and usable_pool_skus(ledger, pool, now):
                            still_usable = True
                            break
                if not still_usable:
                    cooldowns[profile] = {
                        "until": min(
                            float(row.get("until"))
                            for row in sku_rows.values()
                            if isinstance(row, dict)
                            and isinstance(row.get("until"), (int, float))
                            and not isinstance(row.get("until"), bool)
                        ) if sku_rows else now + effective,
                        "scope": "all_models_cooling",
                        "at": _iso_or_now(now),
                        "failures": failures,
                        "reason": "All approved models cooling",
                        "detail": " ".join(str(detail or "").split())[:500],
                    }
                    _propagate_shared_bucket_cooldown(
                        ledger, cooldowns, profile,
                        now=now, effective=effective,
                        reason=reason, detail=detail,
                    )
                    ledger["profileQuotaCooldowns"] = cooldowns
            else:
                return False
            tmp = target.with_suffix(target.suffix + f".tmp.{os.getpid()}")
            tmp.write_text(
                json.dumps(ledger, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
            os.replace(tmp, target)
    except OSError:
        return False
    # Feed the elastic controller AFTER releasing the ledger lock (flock is
    # per open file description; re-entering the same lock in-process blocks).
    if changed and is_concurrency_wall_failure(reason, detail):
        try:
            from hermes_cli import elastic_concurrency as _elastic

            _elastic.note_quota_wall(
                profile,
                detail=f"{reason} {detail}".strip(),
                path=target,
            )
        except Exception:
            pass
    return changed


def pool_profiles_ordered(pool: dict) -> list[str]:
    ordered: list[str] = []
    value = pool.get("profiles") if isinstance(pool, dict) else None
    if isinstance(value, list):
        for item in value:
            if isinstance(item, str) and item.strip() and item.strip() not in ordered:
                ordered.append(item.strip())
    single = pool.get("profile") if isinstance(pool, dict) else None
    if isinstance(single, str) and single.strip() and single.strip() not in ordered:
        ordered.append(single.strip())
    return ordered


def _profile_preferred_model(profile: str) -> Optional[str]:
    """Read-only preference hint from the profile's existing config.yaml."""
    try:
        root = Path(os.environ.get("HERMES_HOME") or (Path.home() / ".hermes"))
        profile_dir = root if root.name == profile else root / "profiles" / profile
        text = (profile_dir / "config.yaml").read_text(encoding="utf-8")
        try:
            import yaml

            cfg = yaml.safe_load(text) or {}
            model_cfg = cfg.get("model") or {}
            value = model_cfg.get("default") or model_cfg.get("model")
            if isinstance(value, str) and value.strip():
                return value.strip()
        except Exception:
            import re as _re

            match = _re.search(
                r"(?ms)^model:\s*\n(?:[ \t]+.*\n)*?[ \t]+default:\s*['\"]?([^'\"\n#]+)",
                text,
            )
            if match and match.group(1).strip():
                return match.group(1).strip()
    except Exception:
        return None
    return None


def resolve_profile_route(
    profile: str,
    *,
    ledger: Optional[dict] = None,
    path: Optional[os.PathLike | str] = None,
    now: Optional[float] = None,
    allow_paid: bool = False,
    preferred_model: Optional[str] = None,
) -> dict:
    """Resolve one managed profile's live provider/endpoint/model route.

    This is the single mapping from Worker Profile -> ledger Pool -> Provider
    -> Endpoint -> Credential reference -> actual Model. It is pure over the
    one ledger (plus clock); no second registry or vendor-specific branch.
    """
    current = time.time() if now is None else float(now)
    if ledger is None:
        try:
            ledger = read_ledger(path)
        except ValueError:
            return {"eligible": False, "reason": "LEDGER_UNTRUSTED", "profile": profile}
    decision = eligibility(
        ledger, profile=profile, now=current, allow_paid=allow_paid,
    )
    if not decision.get("eligible"):
        return {**decision, "profile": profile, "models": []}
    if profile in active_profile_cooldowns(ledger, current):
        return {**decision, "eligible": False, "reason": "PROFILE_COOLING",
                "profile": profile, "models": []}
    pools = [
        pool for pool in ledger.get("pools", [])
        if isinstance(pool, dict) and profile in pool_profiles(pool)
        and pool.get("id") == decision.get("poolId")
    ]
    if len(pools) != 1:
        return {**decision, "eligible": False, "reason": "RESOURCE_UNKNOWN",
                "profile": profile, "models": []}
    pool = pools[0]
    models = pool_route_models(pool, ledger, current)
    if not models:
        reason = "NO_ELIGIBLE_SKU" if not declared_pool_skus(pool) else "ALL_SKUS_COOLING"
        return {**decision, "eligible": False, "reason": reason,
                "profile": profile, "models": []}
    profile_map = pool.get("profile_models")
    if isinstance(profile_map, dict) and isinstance(profile_map.get(profile), str):
        hint = profile_map[profile].strip()
        if hint in models:
            models = [hint] + [m for m in models if m != hint]
    if isinstance(preferred_model, str) and preferred_model in models:
        models = [preferred_model] + [m for m in models if m != preferred_model]
    credential_id = pool.get("credential_id")
    key_env = pool.get("key_env")
    credential_env = key_env if isinstance(key_env, str) and key_env.strip() else (
        credential_id if isinstance(credential_id, str) and credential_id.strip() else None
    )
    provider = pool.get("provider")
    base_url = pool.get("base_url") or pool.get("endpoint") or ""
    return {
        **decision,
        "eligible": True,
        "reason": "ELIGIBLE",
        "profile": profile,
        "model": models[0],
        "models": models,
        "provider": provider,
        "baseUrl": base_url,
        "endpoint": pool.get("endpoint") or base_url,
        "resourceId": f"native:{decision.get('poolId')}:{models[0]}",
        "tier": pool.get("resource_tier"),
        "entitlement": pool.get("entitlement"),
        "credentialEnv": credential_env,
        "credentialId": credential_id,
        "credentialSource": pool.get("credential_source"),
        "keychainService": pool.get("keychain_service")
        or "com.hermes.design-workbench",
        "candidateSource": "AROVA-UNIFIED-RESOURCE-LEDGER",
    }


_TIER_RANK = {"L1_FREE": 0, "L2_SUBSCRIPTION_PREPAID": 1, "L3_PAY_AS_YOU_GO": 2}


def select_work_route(
    ledger: Optional[dict] = None,
    *,
    path: Optional[os.PathLike | str] = None,
    now: Optional[float] = None,
    allow_paid: bool = True,
    exclude_profiles: Optional[set[str]] = None,
) -> dict:
    """Select the first eligible route across the ONE ledger.

    Pool order is Owner-controlled ledger order within the existing tier
    order (L1 free first, then already-authorized L2 prepaid; L3 requires
    explicit allow_paid). No provider/model name is hardcoded here.
    """
    current = time.time() if now is None else float(now)
    if ledger is None:
        try:
            ledger = read_ledger(path)
        except ValueError:
            return {"eligible": False, "reason": "LEDGER_UNTRUSTED", "models": []}
    if not isinstance(ledger, dict) or not isinstance(ledger.get("pools"), list):
        return {"eligible": False, "reason": "LEDGER_UNTRUSTED", "models": []}
    excluded = set(exclude_profiles or ())
    indexed = list(enumerate(ledger["pools"]))
    indexed.sort(key=lambda item: (
        _TIER_RANK.get(str(item[1].get("resource_tier") or "").upper(), 0),
        item[0],
    ))
    last_reason = "RESOURCE_UNKNOWN"
    for _, pool in indexed:
        if not isinstance(pool, dict):
            continue
        pool_id = pool.get("id")
        if not isinstance(pool_id, str) or not pool_id:
            continue
        for profile in pool_profiles_ordered(pool):
            if profile in excluded:
                continue
            route = resolve_profile_route(
                profile, ledger=ledger, now=current, allow_paid=allow_paid,
                preferred_model=_profile_preferred_model(profile),
            )
            if route.get("eligible") and route.get("poolId") == pool_id:
                return route
            last_reason = route.get("reason") or last_reason
    return {"eligible": False, "reason": last_reason, "models": []}


def eligibility(
    ledger: Any,
    *,
    profile: Optional[str] = None,
    resource_id: Optional[str] = None,
    quota_pool_id: Optional[str] = None,
    now: Optional[float] = None,
    billing_lane: Optional[str] = None,
    allow_paid: bool = False,
) -> dict:
    """The one fail-closed eligibility decision for NEW model work.

    Pure: it reads only the supplied ledger object and clock.  Identity,
    lifecycle, Owner status, cooldown, entitlement expiry, capacity and the
    paid-lane authorization are checked in a fixed order; a historical
    success, alias or rename can never override any of them.
    """
    current = time.time() if now is None else float(now)
    if not math.isfinite(current) or current <= 0:
        raise ValueError("B05_ELIGIBILITY_CLOCK_INVALID")
    base = {
        "resourceId": resource_id,
        "profile": profile,
        "quotaPoolId": quota_pool_id,
        "poolId": None,
        "lifecycle": None,
        "ledgerUpdatedAt": None,
    }

    def reject(reason: str) -> dict:
        return {**base, "eligible": False, "reason": reason}

    if not isinstance(ledger, dict):
        return reject("LEDGER_UNTRUSTED")
    pools = ledger.get("pools")
    if not isinstance(pools, list) or not pools:
        return reject("LEDGER_UNTRUSTED")
    observed = _parse_timestamp(ledger.get("updated_at"))
    if observed is None or observed - current > FUTURE_SKEW_SECONDS:
        return reject("LEDGER_UNTRUSTED")
    if any(not isinstance(pool, dict) for pool in pools):
        return reject("LEDGER_UNTRUSTED")
    if profile is None and resource_id is None and quota_pool_id is None:
        return reject("RESOURCE_UNKNOWN")
    matching = [
        pool for pool in pools
        if (resource_id is None or resource_id in pool_resource_ids(pool))
        and (profile is None or profile in pool_profiles(pool))
        and (quota_pool_id is None or pool_quota_identity(pool) == quota_pool_id)
    ]
    if not matching:
        return reject("RESOURCE_UNKNOWN")
    identities = {
        pool_quota_identity(pool) or f"index:{pools.index(pool)}" for pool in matching
    }
    if len(identities) > 1:
        return reject("LEDGER_UNTRUSTED")

    primary = matching[0]
    seen = {
        **base,
        "poolId": primary.get("id") if isinstance(primary.get("id"), str) else None,
        "ledgerUpdatedAt": ledger.get("updated_at"),
    }
    for pool in matching:
        lifecycle = pool_lifecycle_state(pool)
        if lifecycle == "DETACHED":
            return {**seen, "lifecycle": lifecycle, "eligible": False, "reason": "RESOURCE_DETACHED"}
        if lifecycle == "DRAINED":
            return {**seen, "lifecycle": lifecycle, "eligible": False, "reason": "RESOURCE_DRAINED"}
        if lifecycle != "ACTIVE":
            return {**seen, "lifecycle": lifecycle, "eligible": False, "reason": "LIFECYCLE_UNKNOWN"}
        fact_reason = pool_fact_reason(pool, current)
        if fact_reason is not None:
            return {**seen, "lifecycle": lifecycle, "eligible": False, "reason": fact_reason}

    lane = billing_lane
    if lane is None:
        lane = pool_billing_lane(primary)
    if lane is not None:
        lane = str(lane).strip().upper()
    if not allow_paid and lane is not None and lane not in _FREE_LANES:
        return {**seen, "lifecycle": "ACTIVE", "eligible": False,
                "reason": "PAID_FALLBACK_NOT_AUTHORIZED"}
    return {
        **seen,
        "lifecycle": "ACTIVE",
        "eligible": True,
        "reason": "ELIGIBLE",
        "quotaPoolId": quota_pool_id or pool_quota_identity(primary),
    }


def enforce(
    *,
    profile: Optional[str] = None,
    resource_id: Optional[str] = None,
    quota_pool_id: Optional[str] = None,
    ledger: Optional[dict] = None,
    path: Optional[os.PathLike | str] = None,
    now: Optional[float] = None,
    billing_lane: Optional[str] = None,
    allow_paid: bool = False,
) -> dict:
    """Evaluate the decision and raise :class:`ResourceNotEligible` on refusal."""
    snapshot = eligibility(
        read_ledger(path) if ledger is None else ledger,
        profile=profile,
        resource_id=resource_id,
        quota_pool_id=quota_pool_id,
        now=now,
        billing_lane=billing_lane,
        allow_paid=allow_paid,
    )
    if not snapshot["eligible"]:
        raise ResourceNotEligible(snapshot)
    return snapshot


def managed_profile_names() -> set[str]:
    """Profiles governed by the company resource ledger (dependency registry)."""
    names: set[str] = set()
    try:
        from hermes_cli import kanban_db

        names |= set(kanban_db.B05_LEDGER_MANAGED_PROFILES)
    except Exception:  # noqa: BLE001 - never break startup on a registry import
        pass
    for env_name in (
        "AROVA_B05_MANAGED_PROFILES",
        "AROVA_B05_LEDGER_MANAGED_PROFILES",
    ):
        for item in os.environ.get(env_name, "").split(","):
            if item.strip():
                names.add(item.strip())
    return names


def is_managed_profile(profile: Optional[str], ledger: Optional[dict] = None) -> bool:
    if not isinstance(profile, str) or not profile.strip():
        return False
    name = profile.strip()
    if name in managed_profile_names():
        return True
    if isinstance(ledger, dict) and isinstance(ledger.get("pools"), list):
        return any(name in pool_profiles(pool) for pool in ledger["pools"] if isinstance(pool, dict))
    return False


def enforce_for_active_profile(
    profile: Optional[str] = None,
    *,
    now: Optional[float] = None,
    allow_paid: bool = False,
) -> Optional[dict]:
    """Gate a direct CLI/ACP/Session model call before any network use.

    Only profiles governed by the company resource ledger are gated, so an
    ordinary personal Hermes profile keeps working.  A managed profile with a
    missing or unreadable ledger fails closed instead of falling through.
    """
    if profile is None:
        try:
            from hermes_cli.profiles import get_active_profile_name

            profile = get_active_profile_name()
        except Exception:  # noqa: BLE001 - absent profile means "not managed"
            profile = None
    try:
        ledger = read_ledger()
    except ValueError:
        ledger = None
    if not is_managed_profile(profile, ledger):
        return None
    if ledger is None:
        raise ResourceNotEligible({
            "eligible": False, "reason": "LEDGER_UNTRUSTED", "profile": profile,
            "resourceId": None, "quotaPoolId": None, "poolId": None,
            "lifecycle": None, "ledgerUpdatedAt": None,
        })
    return enforce(profile=profile, ledger=ledger, now=now, allow_paid=allow_paid)
