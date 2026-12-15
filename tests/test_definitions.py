"""Tests for atlas_dagster definitions and user pipeline assets."""

from dagster import DefaultScheduleStatus, materialize

from atlas_dagster.definitions import defs
from atlas_dagster.defs.assets import (
    active_users,
    active_users_non_empty,
    daily_user_pipeline_schedule,
    raw_users,
    user_metrics_summary,
)


def test_definitions_inventory() -> None:
    repo = defs.get_repository_def()
    assert len(list(repo.asset_graph.asset_nodes)) == 3
    assert len(list(repo.asset_graph.asset_check_keys)) == 1
    assert repo.has_job("user_pipeline_job")
    assert repo.has_schedule_def("daily_user_pipeline_schedule")
    assert daily_user_pipeline_schedule.default_status == DefaultScheduleStatus.STOPPED


def test_user_pipeline_materialization() -> None:
    result = materialize([raw_users, active_users, user_metrics_summary, active_users_non_empty])
    assert result.success

    check_evals = result.get_asset_check_evaluations()
    assert len(check_evals) == 1
    assert check_evals[0].passed is True

    summary = result.output_for_node("user_metrics_summary")
    assert summary["total_active_users"] > 0
    assert summary["unique_companies"] > 0
