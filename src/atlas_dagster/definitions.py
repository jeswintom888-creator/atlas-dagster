"""Top-level Dagster Definitions entrypoint for atlas_dagster."""

from dagster import Definitions

from atlas_dagster.defs.assets import (
    active_users,
    active_users_non_empty,
    daily_user_pipeline_schedule,
    raw_users,
    user_metrics_summary,
    user_pipeline_job,
)

defs = Definitions(
    assets=[raw_users, active_users, user_metrics_summary],
    asset_checks=[active_users_non_empty],
    jobs=[user_pipeline_job],
    schedules=[daily_user_pipeline_schedule],
)
