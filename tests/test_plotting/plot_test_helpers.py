import numpy as np
import pandas as pd
import plotly.graph_objects as go


def drawn_areas_mwh(figure: go.Figure) -> pd.DataFrame:
    """Measures the area plotly draws under each trace of a step chart, in MWh.

    Tests use this to check that the area drawn for a trace equals its energy.
    Each value is counted as a flat step running back to the previous point,
    which is how the "vh" line shape draws it. A blank value leaves a gap,
    which adds no area. A trace that is not drawn as steps fails an assertion.

    I/O Example:
        figure, with one trace named "Gas" through the points:
            x                    y
            2024-07-01 00:00:00  100
            2024-07-01 00:30:00  100
            2024-07-01 02:00:00  300

        returns:
            trace  area_mwh
            Gas    500.0     # 100 MW x 0.5 h + 300 MW x 1.5 h
    """
    areas = [_drawn_area_mwh(trace) for trace in figure.data]
    names = [trace.name for trace in figure.data]
    return pd.DataFrame({"trace": names, "area_mwh": areas})


def _drawn_area_mwh(trace: go.Scatter) -> float:
    assert trace.line.shape == "vh", f"{trace.name} is not drawn as steps"
    y = np.array(trace.y, dtype=float)
    hours = pd.Series(trace.x).diff().dt.total_seconds().to_numpy()[1:] / 3600
    return np.nansum(hours * y[1:])
