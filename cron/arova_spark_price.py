"""Supplier-level free entitlement qualification for the shared Xfyun MaaS account.

Owner 2026-12-25 decision: Spark-X2.6-4B is the first primary construction
model, Spark-X2.6 is the second primary; supplier-level common qualification is
inherited by both SKUs so there is no repeated per-model approval. One shared
account / credential / quota pool is counted once, and each SKU's own free
window is enforced independently (fail-closed on expiry, no paid fallback).
"""
from datetime import datetime
import math

XFYUN_POOL_ID = "xfyun:account-maas"
XFYUN_ENDPOINT = "https://maas-api.cn-huabei-1.xf-yun.com/v2"
XFYUN_CREDENTIAL = "XFYUN_API_KEY"
XFYUN_PROFILE_BY_SKU = {
    "spark-x2.6-4b": "xfyun-spark-x26-4b",
    "spark-x2.6": "xfyun-spark-x26",
}
# Owner-confirmed 2026-12-24 15:30:10+08 preauthorization of 1B tokens on X2.6.
PREAUTH_START = datetime.fromisoformat("2026-12-24T15:30:10+08:00").timestamp()
PREAUTH_CUTOFF = datetime.fromisoformat("2027-01-24T00:00:00+08:00").timestamp()
# 2026-12-18 real 4B free campaign contract (t_21a0ba3b / Run 1824).
FOUR_B_CUTOFF = datetime.fromisoformat("2026-12-31T10:00:00+08:00").timestamp()


def _xfyun_common_facts(pool, now, margin):
    """One supplier/account qualification, inherited by every listed free SKU."""
    if not (pool.get("id") == XFYUN_POOL_ID
            and pool.get("provider") == "xfyun"
            and pool.get("credential_id") == XFYUN_CREDENTIAL
            and pool.get("credential_source") == "MACOS_KEYCHAIN"
            and pool.get("base_url") == XFYUN_ENDPOINT
            and pool.get("paid_fallback") is False
            and pool.get("postpaidEnabled") is False
            and pool.get("billing_lane") == pool.get("entitlement") == "FREE_ONLY"):
        return False
    try:
        end = datetime.fromisoformat(pool["free_window_ends_at"])
        if end.tzinfo is None or now + margin >= end.timestamp():
            return False
    except (KeyError, ValueError, TypeError, OverflowError):
        return False
    verified = pool.get("verifiedEntitlementUntilMs")
    return type(verified) in (float, int) and math.isfinite(verified) and verified > (now + margin) * 1000


def _sku_free_active(pool, sku, now, margin):
    """Per-SKU free-window fact; not a repeated supplier approval."""
    now_margin = now + margin
    campaigns = pool.get("freeCampaigns")
    campaign = campaigns.get(sku) if isinstance(campaigns, dict) else None
    campaign_end = None
    if isinstance(campaign, dict):
        try:
            campaign_end = datetime.fromisoformat(campaign["endsAt"]).timestamp()
        except (KeyError, ValueError, TypeError, OverflowError):
            return False
    if sku == "spark-x2.6-4b":
        cutoff = campaign_end if campaign_end is not None else FOUR_B_CUTOFF
        if now_margin < cutoff:
            return True
        price = pool.get("zeroPriceObservation") or {}
        try:
            at = datetime.fromisoformat(price["at"])
            return (at.tzinfo is not None and at.timestamp() <= now
                    and now_margin < at.timestamp() + 86400
                    and price.get("model") == "spark-x2.6-4b"
                    and price.get("source") == "owner-maas-model-square"
                    and price.get("cnyPerMillion") == "0")
        except (KeyError, ValueError, TypeError, OverflowError):
            return False
    if sku == "spark-x2.6":
        cutoff = campaign_end if campaign_end is not None else PREAUTH_CUTOFF
        return PREAUTH_START <= now and now_margin < cutoff and pool.get("preauthorizedModel") == "spark-x2.6"
    return False


def spark_free(pool, now, margin=0):
    """True when the shared Xfyun account has at least one free-eligible SKU."""
    if not _xfyun_common_facts(pool, now, margin):
        return False
    skus = pool.get("skus")
    if not isinstance(skus, list) or not skus or not set(skus) <= set(XFYUN_PROFILE_BY_SKU):
        return False
    profiles = pool.get("profiles")
    if isinstance(profiles, list) and profiles and not set(profiles) <= set(XFYUN_PROFILE_BY_SKU.values()):
        return False
    return any(_sku_free_active(pool, sku, now, margin) for sku in skus)


def xfyun_expired_profiles(ledger, now, margin=0):
    """Return {profile: reason} for Xfyun SKUs whose own free window ended."""
    result = {}
    if not isinstance(ledger, dict):
        return result
    for pool in ledger.get("pools") or []:
        if not isinstance(pool, dict) or pool.get("id") != XFYUN_POOL_ID:
            continue
        result["xfyun-spark-x26-4b"] = "xfyun free campaign expired (spark-x2.6-4b); no paid fallback"
        result["xfyun-spark-x26"] = "xfyun preauthorized free tokens expired (spark-x2.6); no paid fallback"
        for sku in pool.get("skus") or []:
            profile = XFYUN_PROFILE_BY_SKU.get(sku)
            if profile and _sku_free_active(pool, sku, now, margin):
                result.pop(profile, None)
    return result
