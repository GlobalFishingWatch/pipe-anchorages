import datetime
import logging
from typing import Any, Optional

import apache_beam as beam
from apache_beam.pvalue import PCollection

from gfw.common.beam.pipeline.dag import Dag
from gfw.common.beam.transforms import ReadFromBigQuery
from gfw.common.datetime import datetime_from_date

from pipe_anchorages.core.visit_location_record import VisitLocationRecord
from pipe_anchorages.pipelines.port_visits.config import PortVisitsConfig
from pipe_anchorages.pipelines.port_visits.queries import (
    PortStateTransitionsQuery,
    PortVisitsStateQuery,
)
from pipe_anchorages.pipelines.port_visits.transforms.resume_vessels import ResumeVessel
from pipe_anchorages.transforms.shrink_group_by import ShrinkGroupBy

logger = logging.getLogger(__name__)


class ResumablePortVisitsDag(Dag):
    """Reads the port state transitions of the date range, and the state they start from.

    It walks each vessel's records from its state, and writes the visits and the new state.
    Without `config.incremental` there is no state to read, and the walk starts over: the
    visits are those of the date range alone, which should then start with the data.

    Args:
        config:
            The pipeline's configuration.

        visits_sink:
            Transform that writes the port visits.

        state_sink:
            Transform that writes the state of the vessels at the end of the date range.

        read_from_bigquery_factory:
            Builds the transform that reads from BigQuery.
    """

    def __init__(
        self,
        config: PortVisitsConfig,
        visits_sink: beam.PTransform,
        state_sink: beam.PTransform,
        read_from_bigquery_factory: Any = beam.io.ReadFromBigQuery,
    ) -> None:
        self.config = config
        self.visits_sink = visits_sink
        self.state_sink = state_sink
        self.read_from_bigquery_factory = read_from_bigquery_factory

    def read(self, query: Any, label: str) -> beam.PTransform:
        """Returns the transform that reads a query from BigQuery, labeling its job."""
        return ReadFromBigQuery.from_query(
            query.with_env(self.config.jinja_env),
            label=label,
            read_from_bigquery_factory=self.read_from_bigquery_factory,
            read_from_bigquery_kwargs={"bigquery_job_labels": self.config.labels},
        )

    def read_state(self, pipeline: beam.Pipeline) -> Optional[PCollection]:
        """Returns the state rows of the day before the date range, keyed by vessel.

        None if the run is not incremental.
        """
        config = self.config
        if not config.incremental:
            return None

        query = PortVisitsStateQuery(
            source_state=config.in_state_table,
            day=config.start_date - datetime.timedelta(days=1),
        )
        return (
            pipeline
            | self.read(query, "ReadState")
            | "KeyState" >> beam.Map(lambda row: ((row["ssvid"], row["vessel_id"]), row))
        )

    def apply(self, pipeline: beam.Pipeline) -> PCollection:
        """Applies the transforms to the pipeline.

        Returns:
            The written visits.
        """
        config = self.config
        transitions = PortStateTransitionsQuery(
            source_port_state_transitions=config.bq_in_port_state_transitions,
            source_segment_info=config.bq_in_segment_info,
            start_date=config.start_date,
            end_date=config.end_date,
            bad_segs=config.bad_segs,
        )
        records = (
            pipeline
            | self.read(transitions, "ReadPortStateTransitions")
            | "FromMsg" >> beam.Map(VisitLocationRecord.from_msg)
            | ShrinkGroupBy(
                "ssvid", "vessel_id", record_type=VisitLocationRecord, elements="Transitions",
            )
        )

        state = self.read_state(pipeline)
        if state is None:
            # No state to join: keep the records where they are, so that this fuses with the
            # unshrink. Joining them with an empty state would shuffle each vessel's whole
            # history a second time, as one element.
            grouped = records | "NoState" >> beam.Map(
                lambda element: (element[0], {"records": [element[1]], "state": []})
            )
        else:
            grouped = {"records": records, "state": state} | "GroupVessels" >> beam.CoGroupByKey()

        vessels = (
            grouped
            | "ResumeVessels"
            >> beam.ParDo(
                ResumeVessel(
                    in_out_events_args=dict(
                        anchorage_entry_dist=config.anchorage_entry_dist_km,
                        anchorage_exit_dist=config.anchorage_exit_dist_km,
                        stopped_begin_speed=config.stopping_speed_knots,
                        stopped_end_speed=config.starting_speed_knots,
                        min_gap_minutes=config.min_anchorage_gap_minutes,
                        end_time=datetime_from_date(config.end_date),
                    ),
                    max_inter_seg_dist_nm=config.max_inter_seg_dist_nm,
                    as_of_date=config.end_date - datetime.timedelta(days=1),
                )
            ).with_outputs(ResumeVessel.TAG_VISITS, ResumeVessel.TAG_STATE)
        )

        logger.info("Adding WriteState transform...")
        _ = vessels[ResumeVessel.TAG_STATE] | "WriteState" >> self.state_sink

        logger.info("Adding WriteVisits transform...")
        return vessels[ResumeVessel.TAG_VISITS] | "WriteVisits" >> self.visits_sink
