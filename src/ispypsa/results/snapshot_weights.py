import pandas as pd

from ispypsa.pypsa_build.carbon_budgets import _weight_snapshots_by_model_year


def extract_snapshot_weights(snapshots: pd.DataFrame) -> pd.DataFrame:
    """Extracts the hours to multiply each snapshot's MW values by to get
    energy in MWh.

    The time-indexed results give a value in MW for each snapshot the model
    was solved on. Energy can't be worked out from those values alone: with
    tsam segments the snapshots differ in length, and with representative
    weeks each one stands for many hours of the year.

    snapshots is the pypsa-friendly snapshots table of the model that was
    solved: operational_snapshots for an operational model.

    Returns a table with one row per snapshot, to merge onto a results table
    on investment_period and timestep. Its columns are:

    - investment_period, timestep: the two columns that identify a snapshot,
      as in the other results tables.
    - model_year: the model year the snapshot falls in. An investment period
      can cover several.
    - duration_hours: the length of the snapshot. MW times this gives the
      energy within the snapshot itself.
    - hours_represented: duration_hours scaled so that the snapshots of each
      model year sum to 8760. MW times this, summed over a model year, gives
      that year's energy. It is not PyPSA's snapshot weighting, which is
      scaled to 8760 hours per investment period, not per model year.

    I/O Example:
        snapshots:
            investment_periods  snapshots            model_year  stores
            2030                2029-07-01 00:30:00  2030        0.5
            2030                2029-07-01 02:00:00  2030        1.5   # a segment of three half-hours
            2030                2030-07-01 00:30:00  2031        0.5   # the only snapshot in 2031

        returns:
            investment_period  timestep             model_year  duration_hours  hours_represented
            2030               2029-07-01 00:30:00  2030        0.5             2190.0   # 8760 x 0.5 / 2
            2030               2029-07-01 02:00:00  2030        1.5             6570.0   # 8760 x 1.5 / 2
            2030               2030-07-01 00:30:00  2031        0.5             8760.0
    """
    hours_represented = _weight_snapshots_by_model_year(snapshots).reset_index()
    weights = snapshots.rename(
        columns={
            "investment_periods": "period",
            "snapshots": "timestep",
            "stores": "duration_hours",
        }
    )
    weights["timestep"] = pd.to_datetime(weights["timestep"])
    weights = weights.merge(hours_represented, on=["period", "timestep", "model_year"])
    weights = weights.rename(columns={"period": "investment_period"})
    return weights[
        [
            "investment_period",
            "timestep",
            "model_year",
            "duration_hours",
            "hours_represented",
        ]
    ]
