from dagster import Definitions, load_assets_from_package_module

from dagster_repository import assets
from dagster_repository.sensors import on_ticker_update_sensor
from dagster_repository.jobs import (
    materialize_ticker_job,
    materialize_ticker_meta_job
)
from dagster_repository.schedules import (
    analysis_etf_pipeline_daily_schedule,
    materialize_ticker_job_daily_schedule,
    sync_etf_pipeline_daily_schedule
)
from dagster_repository.resources import sqlite_resource


defs = Definitions(
    assets=load_assets_from_package_module(assets),
    jobs=[
        materialize_ticker_job,
        materialize_ticker_meta_job
    ],
    schedules=[
        sync_etf_pipeline_daily_schedule,
        analysis_etf_pipeline_daily_schedule,
        materialize_ticker_job_daily_schedule,
    ],
    sensors=[on_ticker_update_sensor],
    resources={
        'db': sqlite_resource
    }
)
