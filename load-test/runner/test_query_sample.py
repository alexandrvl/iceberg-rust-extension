from query_sample import key_sample_sql, scan_ran


def test_key_sample_sql_orders_randomly_beyond_the_first_rows():
    sql = key_sample_sql("iceberg.metering.meter_readings", 2000)
    assert "ORDER BY random()" in sql
    assert "LIMIT 2000" in sql
    assert "WHERE active LIMIT" not in sql


def test_data_scan_zero_is_not_proof_a_scan_did_not_run():
    assert scan_ran({"used_index": False, "data_scan_us": 0})
    assert scan_ran({"used_index": True, "data_scan_us": 12})
    assert scan_ran({"used_index": True, "sidecar_scan_files": 3})
    assert not scan_ran({"used_index": True, "data_scan_us": 0, "sidecar_scan_files": 0})
