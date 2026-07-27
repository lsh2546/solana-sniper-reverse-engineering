from pathlib import Path

import duckdb


def test_bought_feature_cutoff_if_artifact_exists():
    path = Path("work/artifacts/bought_features.parquet")
    if not path.exists():
        return
    con = duckdb.connect()
    invalid = con.execute(
        """
        SELECT count(*) FROM read_parquet(?)
        WHERE max_source_time IS NOT NULL
          AND max_source_time >= t_decision
        """,
        [str(path)],
    ).fetchone()[0]
    assert invalid == 0

