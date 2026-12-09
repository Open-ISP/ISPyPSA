import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

from ispypsa.pypsa_build import build_pypsa_network, update_network_timeseries


def test_expand_then_operate():
    """
    Test expanding the network with two snapshots per year for two single-year investment
    periods and then operating the two years with five snapshot in each year.

    The example uses:
    - A single bus
    - Three generators: solar, wind, and gas (fixed capacity)

    CAPACITY EXPANSION PHASE:
    - Two snapshots per investment period: one normal, one peak
    - Normal demand: 100MW in 2025, 120MW in 2026
    - Peak demand: 150MW in 2025, 180MW in 2026
    - Generator parameters:
        - Solar:
            - Capital cost 0.4 $/MW (very low to force build to displace gas)
            - marginal cost 0 $/MWh
            - availability 0.5 (50%) in normal, 0 in peak
            - Limited to 100MW max capacity
        - Wind:
            - Capital cost 0.5 $/MW (very low to force build to displace gas, but higher
              than solar)
            - marginal cost 0 $/MWh
            - availability 0.4 (40%) in normal 0 in peak
            - Limited to 200MW max capacity
        - Gas:
            - Fixed capacity of 200MW (not extendable)
            - marginal cost 100 $/MWh

    Expected capacity expansion results:
    - Solar: 100MW built (provides 50MW at 50% availability)
    - Wind: 175MW built (provides 70MW at 40% availability)
    - Gas: 200MW (fixed)

    OPERATIONAL PHASE:
    - Five snapshots per investment period with simplified patterns
    - Solar availability: [0, 0, 1, 0, 0] (only available at noon)
    - Wind availability: [1, 0, 0, 0, 1] (only available at night)
    - Demand: Flat 100MW in 2025, flat 120MW in 2026

    Expected operational results (generation):
    - Solar: [0, 0, 100, 0, 0] in both years
    - Wind:
        - 2025: [100, 0, 0, 0, 100]
        - 2026: [120, 0, 0, 0, 120]
    - Gas:
        - 2025: [0, 100, 0, 100, 0]
        - 2026: [0, 120, 20, 120, 0]
    """

    # Create temporary directory for the test
    with tempfile.TemporaryDirectory() as tmpdir:
        temp_dir = Path(tmpdir)

        # Create directories for time series data
        solar_dir = temp_dir / "solar_traces"
        wind_dir = temp_dir / "wind_traces"
        demand_dir = temp_dir / "demand_traces"

        solar_dir.mkdir()
        wind_dir.mkdir()
        demand_dir.mkdir()

        # 1. Create capacity expansion snapshots (TWO per investment period - normal and peak)
        capacity_expansion_snapshots = pd.DataFrame(
            {
                "investment_periods": [2025, 2025, 2026, 2026],
                "snapshots": pd.to_datetime(
                    [
                        "2025-01-01 12:00",  # Normal snapshot
                        "2025-01-15 18:00",  # Peak snapshot
                        "2026-01-01 12:00",  # Normal snapshot
                        "2026-01-15 18:00",  # Peak snapshot
                    ],
                ),
                "generators": 1.0,
                "objective": 1.0,
                "stores": 1.0,
            }
        )

        # Make sure discount rate is effectively zero by using equal weights
        # This makes the optimization simple and deterministic

        # 2. Create PyPSA friendly input tables
        buses = pd.DataFrame(
            {
                "name": ["bus1"],
            }
        )

        generators = pd.DataFrame(
            {
                "name": ["solar", "wind", "gas"],
                "carrier": ["Solar", "Wind", "Gas"],
                "bus": ["bus1", "bus1", "bus1"],
                "p_nom": [0, 0, 200],  # Gas starts with 200MW capacity
                "p_nom_extendable": [True, True, False],  # Gas not extendable
                "p_nom_max": [100, 200, 200],  # Build limits
                "capital_cost": [
                    0.4,
                    0.5,
                    0,
                ],  # capital cost (very low so wind solar are built to displace gas)
                "marginal_cost": [0, 0, 100],  # Marginal costs in $/MWh
            }
        )

        investment_period_weights = pd.DataFrame(
            {
                "period": [2025, 2026],
                "years": [1, 1],
                "objective": [1, 1],  # Equal weights for both years (no discounting)
            }
        )

        # Empty custom constraints
        custom_constraints_lhs = pd.DataFrame()
        custom_constraints_rhs = pd.DataFrame()
        custom_constraints_generators = pd.DataFrame()

        # Compile all inputs
        pypsa_friendly_inputs = {
            "snapshots": capacity_expansion_snapshots,
            "buses": buses,
            "generators": generators,
            "investment_period_weights": investment_period_weights,
            "custom_constraints_lhs": custom_constraints_lhs,
            "custom_constraints_rhs": custom_constraints_rhs,
            "custom_constraints_generators": custom_constraints_generators,
        }

        # 3. Create time series data for capacity expansion
        # Simple time series data with deterministic values
        solar_cap_exp = pd.DataFrame(
            {
                "investment_periods": [2025, 2025, 2026, 2026],
                "snapshots": pd.to_datetime(
                    [
                        "2025-01-01 12:00",
                        "2025-01-15 18:00",
                        "2026-01-01 12:00",
                        "2026-01-15 18:00",
                    ]
                ),
                "p_max_pu": [0.5, 0.0, 0.5, 0.0],  # 50% normal, 0% peak
            }
        )

        wind_cap_exp = pd.DataFrame(
            {
                "investment_periods": [2025, 2025, 2026, 2026],
                "snapshots": pd.to_datetime(
                    [
                        "2025-01-01 12:00",
                        "2025-01-15 18:00",
                        "2026-01-01 12:00",
                        "2026-01-15 18:00",
                    ]
                ),
                "p_max_pu": [0.4, 0.0, 0.4, 0.0],  # 40% normal, 0% peak
            }
        )

        demand_cap_exp = pd.DataFrame(
            {
                "investment_periods": [2025, 2025, 2026, 2026],
                "snapshots": pd.to_datetime(
                    [
                        "2025-01-01 12:00",
                        "2025-01-15 18:00",
                        "2026-01-01 12:00",
                        "2026-01-15 18:00",
                    ]
                ),
                "p_set": [100, 150, 120, 180],  # Normal and peak demand
            }
        )

        # Save capacity expansion time series data
        solar_cap_exp.to_parquet(solar_dir / "solar.parquet")
        wind_cap_exp.to_parquet(wind_dir / "wind.parquet")
        demand_cap_exp.to_parquet(demand_dir / "bus1.parquet")

        # 4. Build PyPSA network for capacity expansion
        network = build_pypsa_network(pypsa_friendly_inputs, temp_dir)

        # 5. Run capacity expansion optimization
        network.optimize.solve_model(solver_name="highs")

        # Save the capacity expansion results
        cap_exp_results = {
            "solar": network.generators.loc["solar", "p_nom_opt"],
            "wind": network.generators.loc["wind", "p_nom_opt"],
            "gas": network.generators.loc["gas", "p_nom_opt"],
        }

        # 6. Create operational snapshots (5 per year)
        operational_snapshots = pd.DataFrame(
            {
                "investment_periods": np.repeat([2025, 2026], 5),
                "snapshots": pd.to_datetime(
                    [
                        # 2025 snapshots - midnight, 6am, noon, 6pm, midnight
                        "2025-01-01 00:00",
                        "2025-01-01 06:00",
                        "2025-01-01 12:00",
                        "2025-01-01 18:00",
                        "2025-01-02 00:00",
                        # 2026 snapshots - same times
                        "2026-01-01 00:00",
                        "2026-01-01 06:00",
                        "2026-01-01 12:00",
                        "2026-01-01 18:00",
                        "2026-01-02 00:00",
                    ]
                ),
                "generators": 1.0,
                "objective": 1.0,
                "stores": 1.0,
            }
        )

        # 7. Create operational time series data with simple deterministic patterns
        # Solar: only available at noon
        solar_op = pd.DataFrame(
            {
                "investment_periods": np.repeat([2025, 2026], 5),
                "snapshots": pd.to_datetime(
                    [
                        # 2025 snapshots
                        "2025-01-01 00:00",
                        "2025-01-01 06:00",
                        "2025-01-01 12:00",
                        "2025-01-01 18:00",
                        "2025-01-02 00:00",
                        # 2026 snapshots
                        "2026-01-01 00:00",
                        "2026-01-01 06:00",
                        "2026-01-01 12:00",
                        "2026-01-01 18:00",
                        "2026-01-02 00:00",
                    ]
                ),
                "p_max_pu": [0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0],
                # Only at noon
            }
        )

        # Wind: only available at midnight
        wind_op = pd.DataFrame(
            {
                "investment_periods": np.repeat([2025, 2026], 5),
                "snapshots": pd.to_datetime(
                    [
                        # 2025 snapshots
                        "2025-01-01 00:00",
                        "2025-01-01 06:00",
                        "2025-01-01 12:00",
                        "2025-01-01 18:00",
                        "2025-01-02 00:00",
                        # 2026 snapshots
                        "2026-01-01 00:00",
                        "2026-01-01 06:00",
                        "2026-01-01 12:00",
                        "2026-01-01 18:00",
                        "2026-01-02 00:00",
                    ]
                ),
                "p_max_pu": [1.0, 0.0, 0.0, 0.0, 1.0, 1.0, 0.0, 0.0, 0.0, 1.0],
                # Only at midnight
            }
        )

        # Demand: flat load profile
        demand_op = pd.DataFrame(
            {
                "investment_periods": np.repeat([2025, 2026], 5),
                "snapshots": pd.to_datetime(
                    [
                        # 2025 snapshots
                        "2025-01-01 00:00",
                        "2025-01-01 06:00",
                        "2025-01-01 12:00",
                        "2025-01-01 18:00",
                        "2025-01-02 00:00",
                        # 2026 snapshots
                        "2026-01-01 00:00",
                        "2026-01-01 06:00",
                        "2026-01-01 12:00",
                        "2026-01-01 18:00",
                        "2026-01-02 00:00",
                    ]
                ),
                "p_set": [
                    100,
                    100,
                    100,
                    100,
                    100,
                    120,
                    120,
                    120,
                    120,
                    120,
                ],  # Flat demand
            }
        )

        # Save operational time series data, overwriting the capacity expansion data
        solar_op.to_parquet(solar_dir / "solar.parquet")
        wind_op.to_parquet(wind_dir / "wind.parquet")
        demand_op.to_parquet(demand_dir / "bus1.parquet")

        # 8. Update network time series data
        update_network_timeseries(
            network, pypsa_friendly_inputs, operational_snapshots, temp_dir
        )

        # 9. Fix optimal capacities and run operational optimization
        network.optimize.fix_optimal_capacities()

        network.optimize.solve_model()

        # 10. Verify the results
        # 10.1 Check capacity expansion results
        np.testing.assert_allclose(
            cap_exp_results["solar"],
            100,
            rtol=1e-5,
            err_msg="Should build exactly 100 MW of solar (limited by p_nom_max)",
        )
        np.testing.assert_allclose(
            cap_exp_results["wind"],
            175,
            rtol=1e-5,
            err_msg="Should build exactly 175 MW of wind",
        )
        np.testing.assert_allclose(
            cap_exp_results["gas"],
            200,
            rtol=1e-5,
            err_msg="Gas should remain at fixed 200 MW capacity",
        )

        # 10.2 Check operational results
        solar_output = network.generators_t.p["solar"]
        wind_output = network.generators_t.p["wind"]
        gas_output = network.generators_t.p["gas"]

        # Expected generation patterns for each generator
        expected_solar = np.array([0, 0, 100, 0, 0, 0, 0, 100, 0, 0])
        expected_wind = np.array([100, 0, 0, 0, 100, 120, 0, 0, 0, 120])
        expected_gas = np.array([0, 100, 0, 100, 0, 0, 120, 20, 120, 0])

        # Test that generation follows expected patterns
        np.testing.assert_allclose(
            solar_output,
            expected_solar,
            rtol=1e-5,
            atol=1e-5,
            err_msg="Solar generation doesn't match expected pattern",
        )
        np.testing.assert_allclose(
            wind_output,
            expected_wind,
            rtol=1e-5,
            atol=1e-5,
            err_msg="Wind generation doesn't match expected pattern",
        )
        np.testing.assert_allclose(
            gas_output,
            expected_gas,
            rtol=1e-5,
            atol=1e-5,
            err_msg="Gas generation doesn't match expected pattern",
        )

        # 10.3 Verify that total generation matches demand
        demand = network.loads_t.p_set["load_bus1"]
        total_generation = solar_output + wind_output + gas_output

        np.testing.assert_allclose(
            total_generation,
            demand,
            rtol=1e-5,
            atol=1e-5,
            err_msg="Total generation doesn't match demand",
        )


def test_update_timeseries_with_matching_snapshots(csv_str_to_df):
    """Test that update_network_timeseries works when operational snapshots match
    capacity expansion snapshots (same values). This triggers a pandas bug where
    DataFrame.reindex() on a MultiIndex loses the .name attribute when old and new
    index values are identical, which breaks pypsa 1.0's xarray model builder.
    """
    with tempfile.TemporaryDirectory() as tmpdir:
        temp_dir = Path(tmpdir)

        solar_dir = temp_dir / "solar_traces"
        wind_dir = temp_dir / "wind_traces"
        demand_dir = temp_dir / "demand_traces"
        solar_dir.mkdir()
        wind_dir.mkdir()
        demand_dir.mkdir()

        # Use the SAME snapshots for both capacity expansion and operational phases
        shared_snapshots_csv = """
        investment_periods,  snapshots,            generators,  objective,  stores
        2025,                2025-01-01 12:00:00,  1.0,         1.0,        1.0
        2025,                2025-01-01 18:00:00,  1.0,         1.0,        1.0
        """
        shared_snapshots = csv_str_to_df(shared_snapshots_csv)
        shared_snapshots["snapshots"] = pd.to_datetime(shared_snapshots["snapshots"])

        buses_csv = """
        name
        bus1
        """
        buses = csv_str_to_df(buses_csv)

        generators_csv = """
        name,  carrier,  bus,   p_nom,  p_nom_extendable,  p_nom_max,  capital_cost,  marginal_cost
        gas,   Gas,      bus1,  200,    False,              200,        0,             50
        """
        generators = csv_str_to_df(generators_csv)

        investment_period_weights_csv = """
        period,  years,  objective
        2025,    1,      1
        """
        investment_period_weights = csv_str_to_df(investment_period_weights_csv)

        pypsa_friendly_inputs = {
            "snapshots": shared_snapshots,
            "buses": buses,
            "generators": generators,
            "investment_period_weights": investment_period_weights,
            "custom_constraints_lhs": pd.DataFrame(),
            "custom_constraints_rhs": pd.DataFrame(),
            "custom_constraints_generators": pd.DataFrame(),
        }

        # Create demand time series file
        demand_csv = """
        investment_periods,  snapshots,            p_set
        2025,                2025-01-01 12:00:00,  100
        2025,                2025-01-01 18:00:00,  100
        """
        demand = csv_str_to_df(demand_csv)
        demand["snapshots"] = pd.to_datetime(demand["snapshots"])
        demand.to_parquet(demand_dir / "bus1.parquet")

        # Build and solve capacity expansion
        network = build_pypsa_network(pypsa_friendly_inputs, temp_dir)
        network.optimize.solve_model(solver_name="highs")

        # Update with the SAME snapshots — this triggers the pandas reindex bug
        update_network_timeseries(
            network, pypsa_friendly_inputs, shared_snapshots.copy(), temp_dir
        )

        # Verify the model was built successfully (no xarray dimension error)
        assert network.model is not None


def test_update_timeseries_applies_operational_snapshot_weightings(
    csv_str_to_df, tmp_path
):
    """The updated network takes every snapshot's weightings from the operational
    snapshots table, whether or not the snapshot was in the capacity expansion model.
    """
    demand_dir = tmp_path / "demand_traces"
    demand_dir.mkdir()

    capacity_expansion_snapshots = csv_str_to_df("""
        investment_periods,  snapshots,            objective,  generators,  stores
        2025,                2025-01-01 01:00:00,  4380.0,     4380.0,      1.0
        2025,                2025-01-01 02:00:00,  4380.0,     4380.0,      1.0
    """)

    # Half-hourly, where capacity expansion is hourly. The first snapshot is also a
    # capacity expansion snapshot; the other two are not.
    operational_snapshots = csv_str_to_df("""
        investment_periods,  snapshots,            objective,  generators,  stores,  model_year
        2025,                2025-01-01 01:00:00,  2920.0,     2920.0,      0.5,     2025
        2025,                2025-01-08 00:30:00,  2920.0,     2920.0,      0.5,     2025
        2025,                2025-01-08 01:00:00,  2920.0,     2920.0,      0.5,     2025
    """)

    buses = csv_str_to_df("""
        name
        bus1
    """)

    generators = csv_str_to_df("""
        name,  carrier,  bus,   p_nom,  p_nom_extendable,  p_nom_max,  capital_cost,  marginal_cost
        gas,   Gas,      bus1,  200,    False,             200,        0,             50
    """)

    investment_period_weights = csv_str_to_df("""
        period,  years,  objective
        2025,    1,      1
    """)

    pypsa_friendly_inputs = {
        "snapshots": capacity_expansion_snapshots,
        "buses": buses,
        "generators": generators,
        "investment_period_weights": investment_period_weights,
        "custom_constraints_lhs": pd.DataFrame(),
        "custom_constraints_rhs": pd.DataFrame(),
        "custom_constraints_generators": pd.DataFrame(),
    }

    capacity_expansion_demand = csv_str_to_df("""
        investment_periods,  snapshots,            p_set
        2025,                2025-01-01 01:00:00,  100
        2025,                2025-01-01 02:00:00,  100
    """)
    capacity_expansion_demand["snapshots"] = pd.to_datetime(
        capacity_expansion_demand["snapshots"]
    )
    capacity_expansion_demand.to_parquet(demand_dir / "bus1.parquet")

    network = build_pypsa_network(pypsa_friendly_inputs, tmp_path)

    operational_demand = csv_str_to_df("""
        investment_periods,  snapshots,            p_set
        2025,                2025-01-01 01:00:00,  100
        2025,                2025-01-08 00:30:00,  100
        2025,                2025-01-08 01:00:00,  100
    """)
    operational_demand["snapshots"] = pd.to_datetime(operational_demand["snapshots"])
    operational_demand.to_parquet(demand_dir / "bus1.parquet")

    update_network_timeseries(
        network, pypsa_friendly_inputs, operational_snapshots, tmp_path
    )

    # Without the operational weightings applied, 2025-01-01 01:00 would keep the
    # capacity expansion weightings (4380, 4380, 1.0) and the two 2025-01-08
    # snapshots would get PyPSA's default of 1.0 in every column. Only the three
    # weighting columns are taken: model_year is a property of the snapshot, not a
    # weighting.
    expected_weightings = csv_str_to_df("""
        period,  timestep,             objective,  generators,  stores
        2025,    2025-01-01 01:00:00,  2920.0,     2920.0,      0.5
        2025,    2025-01-08 00:30:00,  2920.0,     2920.0,      0.5
        2025,    2025-01-08 01:00:00,  2920.0,     2920.0,      0.5
    """)
    expected_weightings["timestep"] = pd.to_datetime(expected_weightings["timestep"])
    pd.testing.assert_frame_equal(
        network.snapshot_weightings.reset_index(), expected_weightings
    )


def test_update_timeseries_applies_operational_marginal_costs(csv_str_to_df, tmp_path):
    """A generator whose marginal_cost names a time series file takes its marginal
    costs from the operational time series files, at every operational snapshot.
    """
    capacity_expansion_marginal_costs_dir = (
        tmp_path / "capacity_expansion" / "marginal_cost_timeseries"
    )
    operational_marginal_costs_dir = (
        tmp_path / "operational" / "marginal_cost_timeseries"
    )
    capacity_expansion_marginal_costs_dir.mkdir(parents=True)
    operational_marginal_costs_dir.mkdir(parents=True)

    capacity_expansion_snapshots = csv_str_to_df("""
        investment_periods,  snapshots,            objective,  generators,  stores
        2025,                2025-01-01 01:00:00,  4380.0,     4380.0,      1.0
        2025,                2025-01-01 02:00:00,  4380.0,     4380.0,      1.0
    """)

    # The first snapshot is also a capacity expansion snapshot; the other two are not.
    operational_snapshots = csv_str_to_df("""
        investment_periods,  snapshots,            objective,  generators,  stores
        2025,                2025-01-01 01:00:00,  2920.0,     2920.0,      1.0
        2025,                2025-01-08 01:00:00,  2920.0,     2920.0,      1.0
        2025,                2025-01-08 02:00:00,  2920.0,     2920.0,      1.0
    """)

    # The marginal_cost "gas" names the file gas.parquet.
    generators = csv_str_to_df("""
        name,  carrier,  bus,   p_nom,  p_nom_extendable,  marginal_cost
        gas,   Gas,      bus1,  200,    False,             gas
    """)

    pypsa_friendly_inputs = {
        "snapshots": capacity_expansion_snapshots,
        "buses": csv_str_to_df("""
            name
            bus1
        """),
        "generators": generators,
        "investment_period_weights": csv_str_to_df("""
            period,  years,  objective
            2025,    1,      1
        """),
        "custom_constraints_lhs": pd.DataFrame(),
        "custom_constraints_rhs": pd.DataFrame(),
    }

    capacity_expansion_marginal_costs = csv_str_to_df("""
        investment_periods,  snapshots,            marginal_cost
        2025,                2025-01-01 01:00:00,  80.0
        2025,                2025-01-01 02:00:00,  80.0
    """)
    capacity_expansion_marginal_costs["snapshots"] = pd.to_datetime(
        capacity_expansion_marginal_costs["snapshots"]
    )
    capacity_expansion_marginal_costs.to_parquet(
        capacity_expansion_marginal_costs_dir / "gas.parquet"
    )

    network = build_pypsa_network(
        pypsa_friendly_inputs, tmp_path / "capacity_expansion"
    )

    # A different value at each snapshot, so the result shows that every value,
    # including the one at the shared snapshot, comes from the operational file.
    operational_marginal_costs = csv_str_to_df("""
        investment_periods,  snapshots,            marginal_cost
        2025,                2025-01-01 01:00:00,  81.0
        2025,                2025-01-08 01:00:00,  82.0
        2025,                2025-01-08 02:00:00,  83.0
    """)
    operational_marginal_costs["snapshots"] = pd.to_datetime(
        operational_marginal_costs["snapshots"]
    )
    operational_marginal_costs.to_parquet(
        operational_marginal_costs_dir / "gas.parquet"
    )

    update_network_timeseries(
        network, pypsa_friendly_inputs, operational_snapshots, tmp_path / "operational"
    )

    expected_marginal_costs = csv_str_to_df("""
        period,  timestep,             gas
        2025,    2025-01-01 01:00:00,  81.0
        2025,    2025-01-08 01:00:00,  82.0
        2025,    2025-01-08 02:00:00,  83.0
    """)
    expected_marginal_costs["timestep"] = pd.to_datetime(
        expected_marginal_costs["timestep"]
    )
    pd.testing.assert_frame_equal(
        network.generators_t.marginal_cost.reset_index(),
        expected_marginal_costs,
        check_names=False,
    )
