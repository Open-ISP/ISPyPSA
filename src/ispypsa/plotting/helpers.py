from datetime import timedelta

import numpy as np
import pandas as pd

# Plotly line shape for a step chart: each value is drawn as a flat line running
# back to the previous point.
_STEP_LINE_SHAPE = "vh"


def _calculate_week_starting(timesteps: pd.Series) -> pd.Series:
    """Calculate the week starting date (Monday) for each timestep.

    Args:
        timesteps: Series of datetime objects

    Returns:
        Series of dates representing the Monday of the week for each timestep.
    """
    return (timesteps - timedelta(seconds=1)).dt.to_period("W").dt.start_time.dt.date


def _add_interval_starts(
    table: pd.DataFrame, snapshot_weights: pd.DataFrame
) -> pd.DataFrame:
    """Adds the time each row's interval starts: its timestep less the
    snapshot's duration_hours in the snapshot_weights results table.

    The duration is rounded to the second, so that a length such as a third of
    an hour, which has no exact value in hours, still gives a start equal to
    the previous interval's end.

    I/O Example:
        table:
            investment_period  timestep             flow_mw
            2025               2024-07-01 00:30:00  100
            2025               2024-07-01 02:00:00  300

        snapshot_weights:
            investment_period  timestep             duration_hours
            2025               2024-07-01 00:30:00  0.5
            2025               2024-07-01 02:00:00  1.5

        returns:
            investment_period  timestep             flow_mw  interval_start
            2025               2024-07-01 00:30:00  100      2024-07-01 00:00:00
            2025               2024-07-01 02:00:00  300      2024-07-01 00:30:00
    """
    weights = snapshot_weights[["investment_period", "timestep", "duration_hours"]]
    weights = weights.copy()
    weights["timestep"] = pd.to_datetime(weights["timestep"])
    table = table.merge(weights, on=["investment_period", "timestep"])
    duration = pd.to_timedelta(table["duration_hours"], unit="h").dt.round("s")
    table["interval_start"] = table["timestep"] - duration
    return table.drop(columns="duration_hours")


def _build_step_coordinates(series: pd.DataFrame, value_column: str) -> pd.DataFrame:
    """Builds the points plotly needs to draw each value of value_column as a
    flat step over its interval, from interval_start to timestep.

    The points are drawn with the "vh" line shape (_STEP_LINE_SHAPE), which
    draws each value as a flat line running back to the previous point. One
    point at the end of each interval is then enough, as long as the previous
    point sits where the interval starts ("o" marks a point):

        300 |        +-----------o
            |        |
        100 |  o-----o
            +--+-----+-----------+--
             00:00 00:30       02:00

    The first interval of a run has no previous point at its start. A run is a
    stretch of intervals with no gap in time between them, such as one
    representative week. So each run gets two extra points at the
    interval_start of its first interval:

    - A blank, which stops the line being joined to the run before it across
      the gap, and takes a stacked area down to zero there.
    - The first interval's value, which gives that interval its width. This
      is the point at 00:00 in the chart above.

    series has one row per interval, with the columns interval_start, timestep
    and value_column. Returns one row per point, in drawing order, with the
    columns time (the x coordinate) and value (the y coordinate).

    I/O Example:
        series (value_column "flow_mw"):
            interval_start       timestep             flow_mw
            2024-07-01 00:00:00  2024-07-01 00:30:00  100
            2024-07-01 00:30:00  2024-07-01 02:00:00  300
            2024-07-08 00:00:00  2024-07-08 00:30:00  200      # starts a new run

        returns:
            time                 value
            2024-07-01 00:00:00         # blank
            2024-07-01 00:00:00  100
            2024-07-01 00:30:00  100
            2024-07-01 02:00:00  300
            2024-07-08 00:00:00         # blank: breaks the line over the gap
            2024-07-08 00:00:00  200
            2024-07-08 00:30:00  200
    """
    series = series.sort_values("timestep")
    starts_a_run = series["interval_start"] != series["timestep"].shift()
    run_starts = series[starts_a_run]

    breaks = pd.DataFrame({"time": run_starts["interval_start"], "value": np.nan})
    run_start_points = pd.DataFrame(
        {"time": run_starts["interval_start"], "value": run_starts[value_column]}
    )
    interval_end_points = pd.DataFrame(
        {"time": series["timestep"], "value": series[value_column]}
    )

    # The sort is stable, so the two points at a run's start stay in this order.
    points = pd.concat([breaks, run_start_points, interval_end_points])
    return points.sort_values("time", kind="stable").reset_index(drop=True)
