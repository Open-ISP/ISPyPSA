from pathlib import Path

import pandas as pd

from ispypsa.config import ModelConfig
from ispypsa.config.validators import TsamConfig, TsamSegmentsConfig
from ispypsa.translator import (
    create_pypsa_friendly_inputs,
    create_pypsa_friendly_snapshots,
    create_pypsa_friendly_timeseries_inputs,
    list_translator_output_files,
)
from ispypsa.translator.create_pypsa_friendly import _flatten_generator_traces
from ispypsa.translator.generators import (
    _translate_ecaa_generators,
    _translate_new_entrant_generators,
)
from ispypsa.translator.snapshots import (
    _add_investment_periods,
    _create_complete_snapshots_index,
)


class DummyConfigOne:
    """Simple dummy config class for testing."""

    def __init__(self):
        # Default configuration that can be modified by tests
        self.temporal = type(
            "obj",
            (object,),
            {
                "year_type": "fy",
                "range": type("obj", (object,), {"start_year": 2025, "end_year": 2026}),
                "capacity_expansion": type(
                    "obj",
                    (object,),
                    {
                        "resolution_min": 60,  # 60-minute intervals for capacity expansion
                        "investment_periods": [2025, 2026],  # Two investment periods
                        "reference_year_cycle": [2018],
                        "aggregation": type(
                            "obj",
                            (object,),
                            {"representative_weeks": [1], "tsam": None},
                        ),
                    },
                ),
                "operational": type(
                    "obj",
                    (object,),
                    {
                        "resolution_min": 30,  # 30-minute intervals for operational
                        "reference_year_cycle": [2018],
                        "horizon": 336,
                        "overlap": 48,
                        "aggregation": type(
                            "obj",
                            (object,),
                            {"representative_weeks": [1, 2], "tsam": None},
                        ),
                    },
                ),
            },
        )


def test_create_pypsa_friendly_snapshots_capacity_expansion():
    """Test create_pypsa_friendly_snapshots with capacity_expansion model_phase."""

    config = DummyConfigOne()

    # Call the function with capacity_expansion
    snapshots = create_pypsa_friendly_snapshots(config, "capacity_expansion")

    # Basic structure assertions
    assert isinstance(snapshots, pd.DataFrame)
    assert "snapshots" in snapshots.columns
    assert "investment_periods" in snapshots.columns

    # Check investment periods (should have both 2025 and 2026)
    assert set(snapshots["investment_periods"].unique()) == {2025, 2026}

    # Check timestamps (should be from the first week of the financial year 2025 and 2026)
    first_date = snapshots["snapshots"].min()
    assert first_date.year == 2024
    assert first_date.month == 7

    # Verify that capacity expansion parameters were used
    # 1. Check resolution (60-minute intervals)
    timestamps = snapshots["snapshots"].sort_values()
    assert (timestamps.iloc[1] - timestamps.iloc[0]).seconds == 60 * 60

    # 2. Check that we got the right number of snapshots:
    # 1 week per year × 2 years at 60-min intervals:
    # = 2 weeks × 7 days × 24 intervals = 336 snapshots
    assert len(snapshots) == 336


def test_create_pypsa_friendly_snapshots_operational():
    """Test create_pypsa_friendly_snapshots with operational model_phase."""

    config = DummyConfigOne()

    # Call the function with operational
    snapshots = create_pypsa_friendly_snapshots(config, "operational")

    # Basic structure assertions
    assert isinstance(snapshots, pd.DataFrame)
    assert "snapshots" in snapshots.columns
    assert "investment_periods" in snapshots.columns

    # For operational mode the investment periods should match the
    # capacity expansion config
    assert set(snapshots["investment_periods"].unique()) == {2025, 2026}

    # Check timestamps start in the right place
    first_date = snapshots["snapshots"].min()
    assert first_date.year == 2024
    assert first_date.month == 7

    # Verify that operational parameters were used
    # 1. Check resolution (30-minute intervals)
    timestamps = snapshots["snapshots"].sort_values()
    assert (timestamps.iloc[1] - timestamps.iloc[0]).seconds == 30 * 60

    # 2. Check that 2 representative weeks were used
    # 2 week per year × 2 years at 30-min intervals:
    # = 4 weeks × 7 days × 48 intervals = 1344 snapshots
    assert len(snapshots) == 1344


def test_create_pypsa_inputs_template_sub_regions(
    sample_model_config: ModelConfig,
    sample_ispypsa_tables: dict[str, pd.DataFrame],
):
    pypsa_tables = create_pypsa_friendly_inputs(
        sample_model_config, sample_ispypsa_tables
    )

    assert "CNSW" in pypsa_tables["buses"]["name"].values
    assert "Central-West Orana REZ" in pypsa_tables["buses"]["name"].values


def test_create_pypsa_friendly_inputs_annuitises_new_entrant_costs_with_wacc(
    csv_str_to_df,
    sample_model_config: ModelConfig,
    sample_ispypsa_tables: dict[str, pd.DataFrame],
):
    """New entrant generator and battery build costs are spread over each unit's
    lifetime at config.wacc, not config.discount_rate."""
    # sample_model_config has wacc 0.06 and discount_rate 0.05.
    pypsa_tables = create_pypsa_friendly_inputs(
        sample_model_config, sample_ispypsa_tables
    )

    generators = pypsa_tables["generators"]
    ccgt = generators.loc[generators["name"].str.startswith("ccgt_cnsw")]
    # ccgt_cnsw_2026: (1,800,000 build cost x 100% LCF + 85,000 connection cost)
    # spread over its 40-year lifetime at 6% is 125,280 a year, plus 12,000 fixed
    # O&M. At the 5% discount rate it would be 109,854 + 12,000 = 121,854.
    expected_ccgt = csv_str_to_df("""
        name,            capital_cost
        ccgt_cnsw_2026,  137280.00
        ccgt_cnsw_2028,  130633.84
    """)
    pd.testing.assert_frame_equal(
        ccgt[["name", "capital_cost"]].reset_index(drop=True),
        expected_ccgt,
        rtol=1e-6,
    )

    batteries = pypsa_tables["batteries"]
    new_batteries = batteries.loc[batteries["name"].str.startswith("NewBattery")]
    # NewBattery1_2026: (2,800,000 build cost x 100% LCF + 55,000 connection cost)
    # spread over its 20-year lifetime at 6% is 248,912 a year, plus 10,000 fixed
    # O&M. NewBattery2 differs only in its fixed O&M (7,000).
    expected_new_batteries = csv_str_to_df("""
        name,              capital_cost
        NewBattery1_2026,  258911.91
        NewBattery1_2028,  241475.00
        NewBattery2_2026,  255911.91
        NewBattery2_2028,  238475.00
    """)
    pd.testing.assert_frame_equal(
        new_batteries[["name", "capital_cost"]]
        .sort_values("name")
        .reset_index(drop=True),
        expected_new_batteries,
        rtol=1e-6,
    )


def test_carbon_budgets_are_not_translated_from_the_old_table_format(
    csv_str_to_df,
    sample_model_config: ModelConfig,
    sample_ispypsa_tables: dict[str, pd.DataFrame],
):
    # Carbon budgets are only translated under use_new_table_format, even when
    # a carbon_budgets table is among the inputs.
    tables = dict(sample_ispypsa_tables)
    tables["carbon_budgets"] = csv_str_to_df("""
        budget_id,         year_from,  year_to,  budget
        nem_2027_to_2028,  2027,       2028,     100.0
    """)

    pypsa_tables = create_pypsa_friendly_inputs(sample_model_config, tables)

    assert "carbon_budgets" not in pypsa_tables
    assert "carbon_budgets" not in list_translator_output_files()


def test_create_pypsa_inputs_template_sub_regions_rezs_not_nodes(
    sample_model_config: ModelConfig,
    sample_ispypsa_tables: dict[str, pd.DataFrame],
):
    sample_model_config.network.nodes.rezs = "attached_to_parent_node"
    pypsa_tables = create_pypsa_friendly_inputs(
        sample_model_config, sample_ispypsa_tables
    )

    # Check all tables except snapshots and snapshot_map (which are created by
    # create_pypsa_friendly_timeseries_inputs)
    timeseries_tables = ["snapshots", "snapshot_map"]
    expected_tables = [
        t for t in list_translator_output_files() if t not in timeseries_tables
    ]
    for table in expected_tables:
        assert table in pypsa_tables.keys()

    assert "CNSW" in pypsa_tables["buses"]["name"].values
    assert "Central-West Orana REZ" not in pypsa_tables["buses"]["name"].values


def test_create_pypsa_inputs_template_single_regions(
    sample_ispypsa_tables: dict[str, pd.DataFrame],
    sample_model_config: ModelConfig,
):
    sample_model_config.network.nodes.regional_granularity = "single_region"
    sample_model_config.network.nodes.rezs = "attached_to_parent_node"
    pypsa_tables = create_pypsa_friendly_inputs(
        sample_model_config, sample_ispypsa_tables
    )

    # Check all tables except snapshots and snapshot_map (which are created by
    # create_pypsa_friendly_timeseries_inputs)
    timeseries_tables = ["snapshots", "snapshot_map"]
    expected_tables = [
        t for t in list_translator_output_files() if t not in timeseries_tables
    ]
    for table in expected_tables:
        assert table in pypsa_tables.keys()

    assert "NEM" in pypsa_tables["buses"]["name"].values
    assert pypsa_tables["links"].empty


class DummyConfigTwo:
    """Simple dummy config class for testing."""

    def __init__(self):
        # Default configuration that can be modified by tests
        self.scenario = "Step Change"
        self.wacc = 0.07
        self.discount_rate = 0.05
        self.temporal = type(
            "obj",
            (object,),
            {
                "year_type": "fy",
                "range": type("obj", (object,), {"start_year": 2025, "end_year": 2025}),
                "path_to_parsed_traces": None,  # Will be set in the test
                "capacity_expansion": type(
                    "obj",
                    (object,),
                    {
                        "resolution_min": 60,
                        "investment_periods": [2025],
                        "reference_year_cycle": [2011],
                        "aggregation": type(
                            "obj",
                            (object,),
                            {"representative_weeks": [1], "tsam": None},
                        ),
                    },
                ),
                "operational": type(
                    "obj",
                    (object,),
                    {
                        "resolution_min": 30,
                        "reference_year_cycle": [2011],
                        "horizon": 336,
                        "overlap": 48,
                        "aggregation": type(
                            "obj",
                            (object,),
                            {"representative_weeks": [1, 2], "tsam": None},
                        ),
                    },
                ),
            },
        )
        self.network = type(
            "obj",
            (object,),
            {"nodes": type("obj", (object,), {"regional_granularity": "sub_regions"})},
        )


def test_create_pypsa_friendly_timeseries_inputs_capacity_expansion(
    tmp_path,
    csv_str_to_df,
    sample_ispypsa_tables: dict[str, pd.DataFrame],
):
    """Test create_pypsa_friendly_timeseries_inputs for capacity expansion mode."""

    # Setup
    config = DummyConfigTwo()

    # Use the trace data that ships with the tests
    parsed_trace_path = Path(__file__).parent.parent / Path("trace_data/isp_2024")
    config.temporal.path_to_parsed_traces = parsed_trace_path

    print(f"Path exists: {parsed_trace_path.exists()}")
    print(f"Absolute path: {parsed_trace_path.resolve()}")
    print(f"Files found: {list(parsed_trace_path.glob('**/*.parquet'))}")

    # Create snapshots for capacity expansion (hourly)
    snapshots = _create_complete_snapshots_index(
        start_year=2025,
        end_year=2025,
        temporal_resolution_min=60,
        year_type="fy",
    )

    snapshots = _add_investment_periods(snapshots, [2025], "fy")

    # only keep the generators that we have test traces for from the fixtures:
    ecaa_generators = sample_ispypsa_tables["ecaa_generators"]
    filtered_ecaa_generators = (
        ecaa_generators.loc[
            ecaa_generators["generator"].isin(
                ["Moree Solar Farm", "Bodangora Wind Farm", "Bayswater", "Eraring"]
            ),
            :,
        ]
        .copy()
        .reset_index()
    )
    sample_ispypsa_tables["ecaa_generators"] = filtered_ecaa_generators

    translated_ecaa_generators = _translate_ecaa_generators(
        sample_ispypsa_tables,
        config.temporal.capacity_expansion.investment_periods,
        config.network.nodes.regional_granularity,
        config.temporal.year_type,
    )

    translated_new_entrant_generators = _translate_new_entrant_generators(
        sample_ispypsa_tables,
        config.temporal.capacity_expansion.investment_periods,
        config.wacc,
        config.network.nodes.regional_granularity,
    )

    generators = pd.concat(
        [translated_ecaa_generators, translated_new_entrant_generators],
        axis=0,
        ignore_index=True,
    )

    # Create output directory
    output_dir = tmp_path / "timeseries_output"

    # Call the function - it now returns snapshots instead of taking them as input
    snapshots, snapshot_map = create_pypsa_friendly_timeseries_inputs(
        config,
        "capacity_expansion",
        sample_ispypsa_tables,
        generators,
        parsed_trace_path,
        output_dir,
    )

    # One representative week at the capacity expansion resolution of 60 min is 168
    # snapshots, so objective and generators are 8760 / 168 and stores is 60 / 60.
    expected_weightings = csv_str_to_df("""
        objective,  generators,  stores
        52.142857,  52.142857,   1.0
    """)
    pd.testing.assert_frame_equal(
        snapshots[["objective", "generators", "stores"]].drop_duplicates(),
        expected_weightings,
    )

    # No tsam aggregation is configured, so no snapshots were merged.
    expected_snapshot_map = csv_str_to_df("""
        investment_periods,  original_snapshots,  snapshots
    """)
    pd.testing.assert_frame_equal(
        snapshot_map, expected_snapshot_map, check_dtype=False
    )

    # Verify outputs
    # The returned snapshots carry the snapshot weightings and the model year.
    assert list(snapshots.columns) == [
        "investment_periods",
        "snapshots",
        "objective",
        "generators",
        "stores",
        "model_year",
    ]

    # 1. Check that solar_traces directory was created with the right files
    solar_dir = output_dir / "solar_traces"
    assert solar_dir.exists()
    assert (solar_dir / "Moree Solar Farm.parquet").exists()

    # 2. Check that wind_traces directory was created with the right files
    wind_dir = output_dir / "wind_traces"
    assert wind_dir.exists()
    assert (wind_dir / "Bodangora Wind Farm.parquet").exists()

    # 3. Check that marginal cost timeseries directory was created with the right files
    marginal_cost_dir = output_dir / "marginal_cost_timeseries"
    assert marginal_cost_dir.exists()
    assert (marginal_cost_dir / "ccgt_cnsw.parquet").exists()
    assert (marginal_cost_dir / "ocgt_small_gt_cnsw.parquet").exists()
    assert (marginal_cost_dir / "large_scale_solar_pv_n3_sat.parquet").exists()
    assert (marginal_cost_dir / "wind_n3_wh.parquet").exists()
    assert (marginal_cost_dir / "large_scale_solar_pv_n2_sat.parquet").exists()
    assert (marginal_cost_dir / "wind_n2_wh.parquet").exists()
    assert (marginal_cost_dir / "bayswater.parquet").exists()
    assert (marginal_cost_dir / "eraring.parquet").exists()
    assert (marginal_cost_dir / "bodangora_wind_farm.parquet").exists()
    assert (marginal_cost_dir / "moree_solar_farm.parquet").exists()

    # 4. Check that demand_traces directory was created with the right files
    demand_dir = output_dir / "demand_traces"
    assert demand_dir.exists()
    assert (demand_dir / "NNSW.parquet").exists()

    # 5. Load and check content of one of the generation files to verify basic structure
    solar_trace = pd.read_parquet(solar_dir / "Moree Solar Farm.parquet")

    # Check structure of the output
    assert "snapshots" in solar_trace.columns
    assert "p_max_pu" in solar_trace.columns
    assert "investment_periods" in solar_trace.columns

    # Verify matching of snapshots to investment periods
    assert set(solar_trace["investment_periods"].unique()) == {2025}

    # 6. And do the same for one of the marginal cost files
    marginal_cost_trace = pd.read_parquet(marginal_cost_dir / "bayswater.parquet")

    # Check structure of the output
    assert "snapshots" in marginal_cost_trace.columns
    assert "marginal_cost" in marginal_cost_trace.columns
    assert "investment_periods" in marginal_cost_trace.columns

    # Verify matching of snapshots to investment periods
    assert set(marginal_cost_trace["investment_periods"].unique()) == {2025}


def test_create_pypsa_friendly_timeseries_inputs_operational(
    tmp_path,
    csv_str_to_df,
    sample_ispypsa_tables: dict[str, pd.DataFrame],
):
    """Test create_pypsa_friendly_timeseries_inputs for operational mode."""

    # Setup
    config = DummyConfigTwo()

    # Use the trace data that ships with the tests
    parsed_trace_path = Path(__file__).parent.parent / Path("trace_data/isp_2024")
    config.temporal.path_to_parsed_traces = parsed_trace_path

    # only keep the generators that we have test traces for from the fixtures:
    ecaa_generators = sample_ispypsa_tables["ecaa_generators"]
    filtered_ecaa_generators = (
        ecaa_generators.loc[
            ecaa_generators["generator"].isin(
                ["Moree Solar Farm", "Bodangora Wind Farm", "Bayswater", "Eraring"]
            ),
            :,
        ]
        .copy()
        .reset_index()
    )
    sample_ispypsa_tables["ecaa_generators"] = filtered_ecaa_generators

    translated_ecaa_generators = _translate_ecaa_generators(
        sample_ispypsa_tables,
        config.temporal.capacity_expansion.investment_periods,
        config.network.nodes.regional_granularity,
        config.temporal.year_type,
    )

    translated_new_entrant_generators = _translate_new_entrant_generators(
        sample_ispypsa_tables,
        config.temporal.capacity_expansion.investment_periods,
        config.wacc,
        config.network.nodes.regional_granularity,
    )

    generators = pd.concat(
        [translated_ecaa_generators, translated_new_entrant_generators],
        axis=0,
        ignore_index=True,
    )

    # Create output directory
    output_dir = tmp_path / "timeseries_output"

    # Call the function
    snapshots, snapshot_map = create_pypsa_friendly_timeseries_inputs(
        config,
        "operational",
        sample_ispypsa_tables,
        generators,
        parsed_trace_path,
        output_dir,
    )

    # Two representative weeks at the operational resolution of 30 min are 672
    # snapshots, so objective and generators are 8760 / 672 and stores is 30 / 60,
    # not the 60 / 60 of the capacity expansion resolution.
    expected_weightings = csv_str_to_df("""
        objective,  generators,  stores
        13.035714,  13.035714,   0.5
    """)
    pd.testing.assert_frame_equal(
        snapshots[["objective", "generators", "stores"]].drop_duplicates(),
        expected_weightings,
    )

    # No tsam aggregation is configured, so no snapshots were merged.
    expected_snapshot_map = csv_str_to_df("""
        investment_periods,  original_snapshots,  snapshots
    """)
    pd.testing.assert_frame_equal(
        snapshot_map, expected_snapshot_map, check_dtype=False
    )

    # Verify outputs
    # The returned snapshots carry the snapshot weightings and the model year.
    assert list(snapshots.columns) == [
        "investment_periods",
        "snapshots",
        "objective",
        "generators",
        "stores",
        "model_year",
    ]

    # 1. Check that solar_traces directory was created with the right files
    solar_dir = output_dir / "solar_traces"
    assert solar_dir.exists()
    assert (solar_dir / "Moree Solar Farm.parquet").exists()

    # 2. Check that wind_traces directory was created with the right files
    wind_dir = output_dir / "wind_traces"
    assert wind_dir.exists()
    assert (wind_dir / "Bodangora Wind Farm.parquet").exists()

    # 3. Check that marginal cost timeseries directory was created with the right files
    marginal_cost_dir = output_dir / "marginal_cost_timeseries"
    assert marginal_cost_dir.exists()
    assert (marginal_cost_dir / "ccgt_cnsw.parquet").exists()
    assert (marginal_cost_dir / "ocgt_small_gt_cnsw.parquet").exists()
    assert (marginal_cost_dir / "large_scale_solar_pv_n3_sat.parquet").exists()
    assert (marginal_cost_dir / "wind_n3_wh.parquet").exists()
    assert (marginal_cost_dir / "large_scale_solar_pv_n2_sat.parquet").exists()
    assert (marginal_cost_dir / "wind_n2_wh.parquet").exists()
    assert (marginal_cost_dir / "bayswater.parquet").exists()
    assert (marginal_cost_dir / "eraring.parquet").exists()
    assert (marginal_cost_dir / "bodangora_wind_farm.parquet").exists()
    assert (marginal_cost_dir / "moree_solar_farm.parquet").exists()

    # 4. Check that demand_traces directory was created with the right files
    demand_dir = output_dir / "demand_traces"
    assert demand_dir.exists()
    assert (demand_dir / "NNSW.parquet").exists()

    # 5. Load and check content of one of the files to verify basic structure
    solar_trace = pd.read_parquet(solar_dir / "Moree Solar Farm.parquet")

    # Check structure of the output
    assert "snapshots" in solar_trace.columns
    assert "p_max_pu" in solar_trace.columns
    assert "investment_periods" in solar_trace.columns

    # Verify only one investment period for operational
    assert set(solar_trace["investment_periods"].unique()) == {2025}

    # 6. And do the same for one of the marginal cost files
    marginal_cost_trace = pd.read_parquet(marginal_cost_dir / "bayswater.parquet")

    # Check structure of the output
    assert "snapshots" in marginal_cost_trace.columns
    assert "marginal_cost" in marginal_cost_trace.columns
    assert "investment_periods" in marginal_cost_trace.columns

    # Verify matching of snapshots to investment periods
    assert set(marginal_cost_trace["investment_periods"].unique()) == {2025}


def test_flatten_generator_traces_none_input():
    """Test _flatten_generator_traces returns None when input is None."""
    result = _flatten_generator_traces(None)
    assert result is None


def test_create_pypsa_friendly_timeseries_inputs_with_tsam_segments(
    tmp_path,
    sample_ispypsa_tables: dict[str, pd.DataFrame],
):
    """Wiring only: the snapshots, the saved traces and the snapshot map all
    come out per segment. How the segments are chosen and weighted is covered in
    test_temporal_aggregation.py."""
    config = DummyConfigTwo()
    config.temporal.capacity_expansion.aggregation.tsam = TsamConfig(
        features="demand", segments=TsamSegmentsConfig(n_segments_per_day=4)
    )
    parsed_trace_path = Path(__file__).parent.parent / Path("trace_data/isp_2024")

    ecaa_generators = sample_ispypsa_tables["ecaa_generators"]
    has_test_traces = ecaa_generators["generator"].isin(
        ["Moree Solar Farm", "Bodangora Wind Farm", "Bayswater", "Eraring"]
    )
    sample_ispypsa_tables["ecaa_generators"] = ecaa_generators[has_test_traces].copy()
    generators = pd.concat(
        [
            _translate_ecaa_generators(
                sample_ispypsa_tables,
                config.temporal.capacity_expansion.investment_periods,
                config.network.nodes.regional_granularity,
                config.temporal.year_type,
            ),
            _translate_new_entrant_generators(
                sample_ispypsa_tables,
                config.temporal.capacity_expansion.investment_periods,
                config.wacc,
                config.network.nodes.regional_granularity,
            ),
        ],
        ignore_index=True,
    )
    output_dir = tmp_path / "timeseries_output"

    snapshots, snapshot_map = create_pypsa_friendly_timeseries_inputs(
        config,
        "capacity_expansion",
        sample_ispypsa_tables,
        generators,
        parsed_trace_path,
        output_dir,
    )

    # One representative week at 60 min resolution is 7 days of 24 snapshots. At
    # 4 segments a day that is 28 segments standing in for 168 snapshots.
    assert list(snapshots.columns) == [
        "investment_periods",
        "snapshots",
        "objective",
        "generators",
        "stores",
        "model_year",
    ]
    assert len(snapshots) == 28
    assert snapshots["stores"].sum() == 168
    assert round(snapshots["objective"].sum(), 6) == 8760

    assert list(snapshot_map.columns) == [
        "investment_periods",
        "original_snapshots",
        "snapshots",
    ]
    assert len(snapshot_map) == 168

    for trace_file in [
        output_dir / "demand_traces" / "NNSW.parquet",
        output_dir / "solar_traces" / "Moree Solar Farm.parquet",
        output_dir / "wind_traces" / "Bodangora Wind Farm.parquet",
        output_dir / "marginal_cost_timeseries" / "bayswater.parquet",
    ]:
        assert len(pd.read_parquet(trace_file)) == 28
