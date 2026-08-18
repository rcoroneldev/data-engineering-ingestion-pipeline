def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


def test_ingest_departments_valid(client):
    payload = {"records": [{"id": 1, "department": "Supply Chain"},
                            {"id": 2, "department": "Engineering"}]}
    r = client.post("/departments/batch", json=payload)
    assert r.status_code == 200
    body = r.json()
    assert body["inserted"] == 2
    assert body["rejected"] == 0


def test_ingest_jobs_valid(client):
    payload = {"records": [{"id": 1, "job": "Recruiter"}, {"id": 2, "job": "Manager"}]}
    r = client.post("/jobs/batch", json=payload)
    assert r.status_code == 200
    assert r.json()["inserted"] == 2


def test_hired_employee_valid_record_is_inserted(client):
    payload = {"records": [{
        "id": 1001, "name": "Marcelo Gonzalez", "datetime": "2021-07-27T16:02:08Z",
        "department_id": 1, "job_id": 1,
    }]}
    r = client.post("/hired_employees/batch", json=payload)
    assert r.status_code == 200
    body = r.json()
    assert body["inserted"] == 1
    assert body["rejected"] == 0


def test_hired_employee_missing_required_field_is_rejected(client):
    payload = {"records": [{
        "id": 1002, "name": "", "datetime": "2021-07-27T16:02:08Z",
        "department_id": 1, "job_id": 1,
    }]}
    r = client.post("/hired_employees/batch", json=payload)
    body = r.json()
    assert body["inserted"] == 0
    assert body["rejected"] == 1


def test_hired_employee_bad_datetime_is_rejected(client):
    payload = {"records": [{
        "id": 1003, "name": "Bad Date", "datetime": "not-a-date",
        "department_id": 1, "job_id": 1,
    }]}
    r = client.post("/hired_employees/batch", json=payload)
    body = r.json()
    assert body["rejected"] == 1
    assert "datetime" in body["errors"][0]["error"]


def test_hired_employee_unknown_department_is_rejected(client):
    payload = {"records": [{
        "id": 1004, "name": "Ghost Dept", "datetime": "2021-07-27T16:02:08Z",
        "department_id": 9999, "job_id": 1,
    }]}
    r = client.post("/hired_employees/batch", json=payload)
    body = r.json()
    assert body["rejected"] == 1
    assert "department_id" in body["errors"][0]["error"]


def test_hired_employee_unknown_job_is_rejected(client):
    payload = {"records": [{
        "id": 1005, "name": "Ghost Job", "datetime": "2021-07-27T16:02:08Z",
        "department_id": 1, "job_id": 9999,
    }]}
    r = client.post("/hired_employees/batch", json=payload)
    body = r.json()
    assert body["rejected"] == 1
    assert "job_id" in body["errors"][0]["error"]


def test_batch_size_over_1000_is_rejected(client):
    records = [{"id": i, "department": f"Dept {i}"} for i in range(2000, 3002)]  # 1002 rows
    r = client.post("/departments/batch", json={"records": records})
    assert r.status_code == 422  # pydantic conlist max_length violation


def test_batch_size_zero_is_rejected(client):
    r = client.post("/departments/batch", json={"records": []})
    assert r.status_code == 422


def test_mixed_batch_partial_success(client):
    """A batch can partially succeed: valid rows inserted, invalid ones rejected+logged."""
    payload = {"records": [
        {"id": 2001, "name": "Valid Person", "datetime": "2021-01-01T00:00:00Z",
         "department_id": 1, "job_id": 1},
        {"id": 2002, "name": "Invalid Person", "datetime": "bad-date",
         "department_id": 1, "job_id": 1},
    ]}
    r = client.post("/hired_employees/batch", json=payload)
    body = r.json()
    assert body["received"] == 2
    assert body["inserted"] == 1
    assert body["rejected"] == 1


def test_backup_and_restore_round_trip(client):
    # ensure there's at least one department row
    client.post("/departments/batch", json={"records": [{"id": 500, "department": "Backup Test"}]})

    backup_resp = client.post("/backup/departments")
    assert backup_resp.status_code == 200
    assert backup_resp.json()["table"] == "departments"

    before = client.get("/departments").json()
    restore_resp = client.post("/restore/departments?mode=replace")
    assert restore_resp.status_code == 200
    after = client.get("/departments").json()
    assert len(before) == len(after)


def test_invalid_records_are_queryable(client):
    client.post("/hired_employees/batch", json={"records": [{
        "id": 3001, "name": "Bad", "datetime": "nope", "department_id": 1, "job_id": 1,
    }]})
    r = client.get("/invalid_records")
    assert r.status_code == 200
    assert len(r.json()) >= 1
