import datetime
from types import SimpleNamespace
from typing import Any, Callable

import apache_beam as beam

from gfw.common.beam.pipeline.base import Pipeline
from gfw.common.beam.pipeline.dag import LinearDag
from gfw.common.beam.pipeline.hooks import (
    create_table_hook,
    delete_events_hook,
    update_table_hook,
)
from gfw.common.beam.transforms import ReadFromBigQuery, WriteToBigQueryWrapper
from gfw.common.bigquery.helper import BigQueryHelper
from gfw.common.datetime import datetime_from_date

from pipe_anchorages import common as cmn
from pipe_anchorages.pipelines.port_visits.dag import ResumablePortVisitsDag
from pipe_anchorages.pipelines.port_visits.hooks import (
    delete_port_visits_hook,
    verify_prior_state_hook,
)
from pipe_anchorages.pipelines.port_visits.queries import PortStateTransitionsQuery
from pipe_anchorages.pipelines.port_visits.config import PortVisitsConfig
from pipe_anchorages.pipelines.port_visits.table_config import (
    PortVisitsStateTableConfig,
    PortVisitsStateTableDescription,
    PortVisitsTableConfig,
    PortVisitsTableDescription,
)
from pipe_anchorages.pipelines.port_visits.transforms.core import DetectPortVisits
from pipe_anchorages.version import __version__


def run(
    config: SimpleNamespace,
    unknown_unparsed_args: tuple = (),
    unknown_parsed_args: dict = None,
    read_from_bigquery_factory: Callable = None,
    write_to_bigquery_factory: Callable = None,
    bq_client_factory: Callable = None,
    **kwargs: Any,
) -> None:
    config = PortVisitsConfig.from_namespace(config)

    if read_from_bigquery_factory is None:
        read_from_bigquery_factory = ReadFromBigQuery.get_client_factory(
            mocked=config.mock_bq_clients
        )
    if write_to_bigquery_factory is None:
        write_to_bigquery_factory = WriteToBigQueryWrapper.get_client_factory(
            mocked=config.mock_bq_clients
        )
    if bq_client_factory is None:
        bq_client_factory = BigQueryHelper.get_client_factory(mocked=config.mock_bq_clients)

    # Ensure that S2 Cell sizes are large enough that we don't miss ports.
    anchorage_visit_max_distance = max(
        config.anchorage_entry_dist_km, config.anchorage_exit_dist_km
    )
    assert anchorage_visit_max_distance * cmn.VISIT_SAFETY_FACTOR < 2 * cmn.approx_visit_cell_size

    end_time = datetime_from_date(config.end_date)

    table_config = PortVisitsTableConfig(
        table_id=config.bq_out_port_visits,
        description=PortVisitsTableDescription(
            version=__version__,
            relevant_params={
                "bq_in_port_state_transitions": config.bq_in_port_state_transitions,
                "bq_in_segment_info": config.bq_in_segment_info,
                "start_date": config.start_date,
                "end_date": config.end_date,
                "bad_segs": config.bad_segs,
                "max_inter_seg_dist_nm": config.max_inter_seg_dist_nm,
                "anchorage_entry_dist_km": config.anchorage_entry_dist_km,
                "anchorage_exit_dist_km": config.anchorage_exit_dist_km,
                "stopping_speed_knots": config.stopping_speed_knots,
                "starting_speed_knots": config.starting_speed_knots,
                "min_anchorage_gap_minutes": config.min_anchorage_gap_minutes,
            },
        ),
    )

    labels = config.labels
    pre_hooks = []
    tables = [table_config]
    if config.bq_out_port_visits_state is None:
        if config.incremental:
            raise ValueError("--incremental needs --bq-out-port-visits-state.")

        dag = _linear_dag(
            config, table_config, end_time, read_from_bigquery_factory, write_to_bigquery_factory
        )
    else:
        # The first sink appends, as an incremental run only deletes what it writes again. A
        # run over the whole history writes all the visits, so it truncates the table.
        write_disposition = beam.io.BigQueryDisposition.WRITE_TRUNCATE
        if config.incremental:
            write_disposition = beam.io.BigQueryDisposition.WRITE_APPEND

        state_table = PortVisitsStateTableConfig(
            table_id=config.bq_out_port_visits_state,
            description=PortVisitsStateTableDescription(
                version=__version__,
                relevant_params={
                    "bq_in_port_state_transitions": config.bq_in_port_state_transitions,
                    "bq_in_segment_info": config.bq_in_segment_info,
                    "start_date": config.start_date,
                    "end_date": config.end_date,
                    "incremental": config.incremental,
                },
            ),
        )
        tables.append(state_table)
        dag = ResumablePortVisitsDag(
            config,
            visits_sink=WriteToBigQueryWrapper(
                table=table_config.table_id,
                schema=table_config.schema,
                write_to_bigquery_factory=write_to_bigquery_factory,
                write_disposition=write_disposition,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            ),
            state_sink=WriteToBigQueryWrapper(
                table=state_table.table_id,
                schema=state_table.schema,
                write_to_bigquery_factory=write_to_bigquery_factory,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            ),
            read_from_bigquery_factory=read_from_bigquery_factory,
        )

    # The tables are created first, as the checks read them (on the first run they do not exist).
    # Then the checks run, and what the run writes again is deleted last, so a failed check
    # deletes nothing.
    pre_hooks = [
        create_table_hook(table, labels=labels, bq_client_factory=bq_client_factory)
        for table in tables
    ]
    if config.bq_out_port_visits_state is not None:
        # A run writes the state of its last day only.
        pre_hooks.append(
            delete_events_hook(
                state_table,
                start_date=config.end_date - datetime.timedelta(days=1),
                end_date=config.end_date,
                labels=labels,
                bq_client_factory=bq_client_factory,
            )
        )
        if config.incremental:
            pre_hooks.insert(
                len(tables),
                verify_prior_state_hook(
                    config.in_state_table,
                    config.bq_out_port_visits,
                    config.start_date - datetime.timedelta(days=1),
                    labels=labels,
                    bq_client_factory=bq_client_factory,
                ),
            )
            pre_hooks.append(
                delete_port_visits_hook(
                    config.bq_out_port_visits,
                    config.in_state_table,
                    config.start_date,
                    config.end_date,
                    labels=labels,
                    bq_client_factory=bq_client_factory,
                )
            )

    pipeline = Pipeline(
        dag=dag,
        pre_hooks=pre_hooks,
        post_hooks=[
            update_table_hook(table, labels=labels, bq_client_factory=bq_client_factory)
            for table in tables
        ],
        unparsed_args=config.unknown_unparsed_args,
        labels=labels,
        **config.unknown_parsed_args,
        **kwargs,
    )

    pipeline.run()


def _linear_dag(
    config: PortVisitsConfig,
    table_config: PortVisitsTableConfig,
    end_time: datetime.datetime,
    read_from_bigquery_factory: Callable,
    write_to_bigquery_factory: Callable,
) -> LinearDag:
    """Returns the DAG that rebuilds the port visits table from the whole date range."""
    return LinearDag(
        sources=[
            ReadFromBigQuery.from_query(
                PortStateTransitionsQuery(
                    source_port_state_transitions=config.bq_in_port_state_transitions,
                    source_segment_info=config.bq_in_segment_info,
                    start_date=config.start_date,
                    end_date=config.end_date,
                    bad_segs=config.bad_segs,
                ).with_env(config.jinja_env),
                label="ReadPortStateTransitions",
                read_from_bigquery_factory=read_from_bigquery_factory,
                read_from_bigquery_kwargs={"bigquery_job_labels": config.labels},
            ),
        ],
        core=DetectPortVisits(
            anchorage_entry_dist_km=config.anchorage_entry_dist_km,
            anchorage_exit_dist_km=config.anchorage_exit_dist_km,
            stopping_speed_knots=config.stopping_speed_knots,
            starting_speed_knots=config.starting_speed_knots,
            min_anchorage_gap_minutes=config.min_anchorage_gap_minutes,
            max_inter_seg_dist_nm=config.max_inter_seg_dist_nm,
            end_time=end_time,
        ),
        sinks=(
            WriteToBigQueryWrapper(
                table=table_config.table_id,
                schema=table_config.schema,
                write_to_bigquery_factory=write_to_bigquery_factory,
                write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            ),
        ),
    )
