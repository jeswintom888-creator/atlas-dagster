"""Sample user analytics assets, asset checks, job, and schedule."""

import json
import urllib.error
import urllib.request
from collections import Counter
from typing import Any

from dagster import (
    AssetCheckResult,
    AssetExecutionContext,
    AssetSelection,
    DefaultScheduleStatus,
    MaterializeResult,
    MetadataValue,
    ScheduleDefinition,
    asset,
    asset_check,
    define_asset_job,
)

JSONPLACEHOLDER_USERS_URL = "https://jsonplaceholder.typicode.com/users"

MOCK_USERS: list[dict[str, Any]] = [
    {"id": 1, "name": "Alice Chen", "email": "alice@example.com", "company": "Northstar Labs", "is_active": True, "plan": "pro"},
    {"id": 2, "name": "Bob Patel", "email": "bob@example.com", "company": "Northstar Labs", "is_active": True, "plan": "enterprise"},
    {"id": 3, "name": "Carla Gomez", "email": "carla@example.com", "company": "Helios Data", "is_active": False, "plan": "free"},
    {"id": 4, "name": "David Kim", "email": "david@example.com", "company": "Helios Data", "is_active": True, "plan": "pro"},
    {"id": 5, "name": "Elena Novak", "email": "elena@example.com", "company": "Vanguard AI", "is_active": False, "plan": "free"},
    {"id": 6, "name": "Frank Ortiz", "email": "frank@example.com", "company": "Vanguard AI", "is_active": True, "plan": "enterprise"},
]


def _fetch_sample_users(timeout_seconds: float = 3.0) -> tuple[list[dict[str, Any]], str]:
    """Fetch sample users from JSONPlaceholder, falling back to local mock data."""
    try:
        req = urllib.request.Request(
            JSONPLACEHOLDER_USERS_URL,
            headers={"Accept": "application/json", "User-Agent": "atlas-dagster/0.1"},
        )
        with urllib.request.urlopen(req, timeout=timeout_seconds) as response:
            payload = json.loads(response.read().decode("utf-8"))

        plans = ("free", "pro", "enterprise")
        normalized: list[dict[str, Any]] = []
        for idx, record in enumerate(payload):
            company = record.get("company", {})
            company_name = company.get("name", "Unknown") if isinstance(company, dict) else str(company)
            normalized.append(
                {
                    "id": record["id"],
                    "name": record["name"],
                    "email": record["email"],
                    "company": company_name,
                    # Deterministic active flag so filtering and checks are reproducible.
                    "is_active": record["id"] % 3 != 0,
                    "plan": plans[idx % len(plans)],
                }
            )
        return normalized, "jsonplaceholder"
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, KeyError):
        return [dict(user) for user in MOCK_USERS], "mock_fallback"


@asset(
    description="Fetches sample user records from JSONPlaceholder (with local mock fallback) and logs row count metadata.",
    group_name="user_pipeline",
)
def raw_users(context: AssetExecutionContext) -> list[dict[str, Any]]:
    users, source = _fetch_sample_users()
    context.log.info(f"Fetched {len(users)} raw user records from source={source}.")
    context.add_output_metadata(
        {
            "row_count": MetadataValue.int(len(users)),
            "source": MetadataValue.text(source),
        }
    )
    return users


@asset(
    description="Filters raw_users for active accounts and emits a MaterializeResult with summary metadata.",
    group_name="user_pipeline",
)
def active_users(
    context: AssetExecutionContext,
    raw_users: list[dict[str, Any]],
) -> MaterializeResult:
    active = [user for user in raw_users if user.get("is_active")]
    inactive_count = len(raw_users) - len(active)
    active_ratio = round(len(active) / len(raw_users), 4) if raw_users else 0.0

    context.log.info(
        f"Filtered {len(active)} active users out of {len(raw_users)} total ({inactive_count} inactive)."
    )
    return MaterializeResult(
        value=active,
        metadata={
            "active_count": MetadataValue.int(len(active)),
            "inactive_count": MetadataValue.int(inactive_count),
            "active_ratio": MetadataValue.float(active_ratio),
        },
    )


@asset(
    description="Calculates aggregate stats for active_users and logs a preview table in Markdown metadata.",
    group_name="user_pipeline",
)
def user_metrics_summary(
    context: AssetExecutionContext,
    active_users: list[dict[str, Any]],
) -> MaterializeResult:
    plan_counts = Counter(user.get("plan", "unknown") for user in active_users)
    company_count = len({user.get("company", "Unknown") for user in active_users})
    total_active = len(active_users)

    summary = {
        "total_active_users": total_active,
        "unique_companies": company_count,
        "users_by_plan": dict(sorted(plan_counts.items())),
    }

    rows = [
        "| Plan | Active Users | Share |",
        "| --- | ---: | ---: |",
    ]
    for plan, count in sorted(plan_counts.items()):
        share = f"{(count / total_active) * 100:.1f}%" if total_active else "0.0%"
        rows.append(f"| {plan} | {count} | {share} |")
    if not plan_counts:
        rows.append("| (none) | 0 | 0.0% |")

    markdown_table = "\n".join(rows)
    context.log.info(f"Computed summary metrics for {total_active} active users across {company_count} companies.")

    return MaterializeResult(
        value=summary,
        metadata={
            "total_active_users": MetadataValue.int(total_active),
            "unique_companies": MetadataValue.int(company_count),
            "preview": MetadataValue.md(markdown_table),
        },
    )


@asset_check(
    asset=active_users,
    description="Verifies that the active_users dataset is non-empty.",
)
def active_users_non_empty(active_users: list[dict[str, Any]]) -> AssetCheckResult:
    count = len(active_users)
    return AssetCheckResult(
        passed=count > 0,
        metadata={
            "active_user_count": MetadataValue.int(count),
        },
    )


user_pipeline_job = define_asset_job(
    name="user_pipeline_job",
    selection=AssetSelection.assets(raw_users, active_users, user_metrics_summary),
    description="Materializes raw_users, active_users, and user_metrics_summary.",
)

daily_user_pipeline_schedule = ScheduleDefinition(
    name="daily_user_pipeline_schedule",
    job=user_pipeline_job,
    cron_schedule="0 0 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
    description="Daily midnight schedule for user_pipeline_job (disabled by default).",
)
