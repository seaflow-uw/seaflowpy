from unittest.mock import patch

import pandas as pd
from click.testing import CliRunner

from seaflowpy.cli import run


def test_hourly_cache_projection_and_latest_hour(tmp_path):
    args = [
        "evt", "sample-hourly", "-o", str(tmp_path), "-c", "5",
        "tests/testcruise_evt_v2/2014_185/2014-07-04T00-00-02+00-00",
        "tests/testcruise_evt_v2/2014_185/2014-07-04T01-17-02+00-00.gz",
        "tests/testcruise_evt_v2/2014_185/2014-07-04T01-30-02+00-00",
    ]
    runner = CliRunner()
    result = runner.invoke(run, [*args, "--exclude-latest-hour"])
    assert result.exit_code == 0, result.output
    outfile, = tmp_path.glob("*.parquet")
    assert outfile.name.startswith("2014-07-04T00-")

    with patch.object(pd, "read_parquet", wraps=pd.read_parquet) as read:
        result = runner.invoke(run, args)
        assert result.exit_code == 0, result.output
        read.assert_called_once_with(outfile, columns=["file_id"])
    assert "2 sampled files" in result.output
    assert len(list(tmp_path.glob("*.parquet"))) == 2
