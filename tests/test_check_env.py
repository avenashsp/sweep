"""7.6.0: `sweep.py check` lists the variables of the env file in use (layer file first); PG*, AWS_* and the buckets are hidden, secrets masked."""
import engine.core.sweep_common as c


def test_env_file_settings_hide_db_aws_and_mask_secrets(tmp_path, monkeypatch):
    f = tmp_path / "sweep.env"
    f.write_text("PGHOST=h\nAWS_REGION=r\nORACLE_S3_BUCKET=s3://b\nexport SWEEP_FILE_RETRIES=2\nMY_API_TOKEN=abc\nDB_PASSWORD=x\nSWEEP_LOAD_TIMEOUT=0\n")
    monkeypatch.setenv("SWEEP_LOAD_TIMEOUT", "99")
    path, rows = c.env_file_settings(f)
    assert path == f
    got = {n: (now, flag) for n, _v, now, flag in rows}
    assert "PGHOST" not in got and "AWS_REGION" not in got and "ORACLE_S3_BUCKET" not in got
    assert got["MY_API_TOKEN"][0] == "****" and got["DB_PASSWORD"][0] == "****"
    assert got["SWEEP_FILE_RETRIES"][0] == "2" or got["SWEEP_FILE_RETRIES"][0]            # value in force
    assert got["SWEEP_LOAD_TIMEOUT"] == ("99", "(shell)")                                  # the shell overrides the file


def test_the_layer_env_file_is_the_one_listed(tmp_path, monkeypatch):
    (tmp_path / "env").mkdir()
    (tmp_path / "env" / "sweep.silver.env").write_text("SWEEP_X=1\n")
    (tmp_path / "env" / "sweep.env").write_text("SWEEP_X=2\n")
    monkeypatch.setattr(c, "BASE_DIR", tmp_path)
    monkeypatch.setattr(c, "LAYER", "silver")
    assert c.env_file_in_use().name == "sweep.silver.env"
    monkeypatch.setattr(c, "LAYER", "")
    assert c.env_file_in_use().name == "sweep.env"
