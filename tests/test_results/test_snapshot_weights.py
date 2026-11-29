import pandas as pd

from ispypsa.results.snapshot_weights import extract_snapshot_weights


def test_snapshots_are_weighted_within_their_model_year_not_investment_period(
    csv_str_to_df,
):
    # The 2030 investment period covers the model years 2030 and 2031. Two
    # half-hours are modelled in 2030 and four in 2031.
    #
    # PyPSA's generators weighting shares 8760 hours between all six, 1460
    # each, so 100 MW throughout would come to 100 x 1460 x 6 = 876 GWh for
    # the two years together, and neither year's energy could be told apart.
    #
    # hours_represented shares 8760 hours within each model year: 4380 each in
    # 2030 and 2190 each in 2031, so 100 MW throughout comes to 876 GWh in
    # 2030 and 876 GWh in 2031.
    snapshots = csv_str_to_df("""
        investment_periods,  snapshots,            objective,  generators,  stores,  model_year
        2030,                2029-07-02 00:30:00,  1460.0,     1460.0,      0.5,     2030
        2030,                2029-07-02 01:00:00,  1460.0,     1460.0,      0.5,     2030
        2030,                2030-07-01 00:30:00,  1460.0,     1460.0,      0.5,     2031
        2030,                2030-07-01 01:00:00,  1460.0,     1460.0,      0.5,     2031
        2030,                2031-01-06 00:30:00,  1460.0,     1460.0,      0.5,     2031
        2030,                2031-01-06 01:00:00,  1460.0,     1460.0,      0.5,     2031
    """)

    result = extract_snapshot_weights(snapshots)

    expected = csv_str_to_df("""
        investment_period,  timestep,             model_year,  duration_hours,  hours_represented
        2030,               2029-07-02 00:30:00,  2030,        0.5,             4380.0
        2030,               2029-07-02 01:00:00,  2030,        0.5,             4380.0
        2030,               2030-07-01 00:30:00,  2031,        0.5,             2190.0
        2030,               2030-07-01 01:00:00,  2031,        0.5,             2190.0
        2030,               2031-01-06 00:30:00,  2031,        0.5,             2190.0
        2030,               2031-01-06 01:00:00,  2031,        0.5,             2190.0
    """)
    expected["timestep"] = pd.to_datetime(expected["timestep"])
    pd.testing.assert_frame_equal(result, expected)


def test_snapshots_covering_the_whole_model_year_stand_for_their_own_length(
    csv_str_to_df,
):
    # Nothing in the model year is left out, so each snapshot stands for
    # exactly its own length. Two 4380 hour snapshots stand in for a full year
    # of half-hours to keep the table short.
    snapshots = csv_str_to_df("""
        investment_periods,  snapshots,            objective,  generators,  stores,  model_year
        2025,                2024-12-30 12:00:00,  4380.0,     4380.0,      4380.0,  2025
        2025,                2025-07-01 00:00:00,  4380.0,     4380.0,      4380.0,  2025
    """)

    result = extract_snapshot_weights(snapshots)

    expected = csv_str_to_df("""
        investment_period,  timestep,             model_year,  duration_hours,  hours_represented
        2025,               2024-12-30 12:00:00,  2025,        4380.0,          4380.0
        2025,               2025-07-01 00:00:00,  2025,        4380.0,          4380.0
    """)
    expected["timestep"] = pd.to_datetime(expected["timestep"])
    pd.testing.assert_frame_equal(result, expected)


def test_snapshots_that_are_segments_of_unequal_length(csv_str_to_df):
    # Two hours of 2025 merged into a segment of one half-hour and a segment
    # of three, stamped with the time each ends. The second is three times as
    # long and stands for three times as much of the year. 2026 has a single
    # one hour segment, which stands for the whole of that year.
    snapshots = csv_str_to_df("""
        investment_periods,  snapshots,            objective,  generators,  stores,  model_year
        2025,                2024-07-01 00:30:00,  2190.0,     2190.0,      0.5,     2025
        2025,                2024-07-01 02:00:00,  6570.0,     6570.0,      1.5,     2025
        2026,                2025-07-01 01:00:00,  8760.0,     8760.0,      1.0,     2026
    """)

    result = extract_snapshot_weights(snapshots)

    expected = csv_str_to_df("""
        investment_period,  timestep,             model_year,  duration_hours,  hours_represented
        2025,               2024-07-01 00:30:00,  2025,        0.5,             2190.0
        2025,               2024-07-01 02:00:00,  2025,        1.5,             6570.0
        2026,               2025-07-01 01:00:00,  2026,        1.0,             8760.0
    """)
    expected["timestep"] = pd.to_datetime(expected["timestep"])
    pd.testing.assert_frame_equal(result, expected)
