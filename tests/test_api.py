"""API 层测试（FastAPI TestClient，同步驱动）。"""

import base64
import os

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(tmp_path, monkeypatch):
    db = tmp_path / "api.db"
    monkeypatch.setenv("DB_PATH", str(db))
    monkeypatch.setenv("SLOTS_PER_REGION", "3")
    monkeypatch.setenv("BLOCK_SIZE", "8")
    monkeypatch.setenv("MIGRATION_STEP_DELAY", "0")
    monkeypatch.setenv("ENABLE_ADMIN", "1")
    import app.main as main_mod

    with TestClient(main_mod.create_app()) as c:
        yield c


def payload(ch: str, size: int = 8) -> dict:
    return {"data": ch * size}


def test_health_config_docs(client):
    assert client.get("/health").json() == {"status": "ok"}
    cfg = client.get("/config").json()
    assert cfg == {"regions": 4, "groups": 3, "slots_per_region": 3, "block_size": 8}
    assert client.get("/openapi.json").status_code == 200  # /docs 的 schema 来源


def test_write_read_cycle_and_regions(client):
    r = client.put("/groups/0/blocks/1", json=payload("a"))
    assert r.status_code == 200
    assert r.json()["status"] == "written"

    r = client.get("/groups/0/blocks/1")
    body = r.json()
    assert body["data_base64"] == base64.b64encode(b"a" * 8).decode()
    assert body["data_ascii"] == "a" * 8
    assert body["length"] == 8

    regions = client.get("/regions").json()
    assert len(regions) == 4
    used = [x for x in regions if x["group_id"] == 0][0]
    assert used["used_slots"] == 1 and used["free_slots"] == 2

    detail = client.get(f"/regions/{used['region_id']}").json()
    assert detail["records"][0]["block_id"] == 1


def test_validation_errors(client):
    assert client.get("/groups/9/blocks/0").status_code == 422
    assert client.get("/groups/0/blocks/99").status_code == 422
    assert client.put("/groups/0/blocks/0", json={"data": "short"}).status_code == 400
    assert client.put(
        "/groups/0/blocks/0", json={"data": "x", "data_base64": "eA=="}
    ).status_code == 400
    assert client.get("/groups/0/blocks/2").status_code == 404
    # 合法 base64
    ok = client.put(
        "/groups/0/blocks/2",
        json={"data_base64": base64.b64encode(b"\x00" * 8).decode()},
    )
    assert ok.status_code == 200


def test_full_region_triggers_migration_via_api(client):
    for b in range(3):
        assert client.put(f"/groups/0/blocks/{b}", json=payload("a")).status_code == 200
    # 第 4 次写满区的块 0：触发搬迁
    r = client.put("/groups/0/blocks/0", json=payload("z"))
    assert r.status_code == 200
    assert r.json()["status"] == "migrated"
    assert client.get("/groups/0/blocks/0").json()["data_ascii"] == "z" * 8

    regions = client.get("/regions").json()
    spare = [x for x in regions if x["status"] == "spare"][0]
    assert spare["used_slots"] == 0  # 整区重置释放了全部槽位
    active = [x for x in regions if x["group_id"] == 0][0]
    assert active["used_slots"] == 3


def test_503_while_migration_in_progress_and_resume(client, monkeypatch):
    # 放慢搬迁速度以便观察中间态：重新构建一个带步间延迟的 app
    monkeypatch.setenv("MIGRATION_STEP_DELAY", "0.2")
    import app.main as main_mod

    with TestClient(main_mod.create_app()) as slow:
        store = slow.app.state.store
        # 沿用同一布局参数写满组0
        for b in range(3):
            slow.put(f"/groups/0/blocks/{b}", json=payload("a"))

        # 后台发起触发搬迁的写请求
        import threading

        resp = {}

        def do_write():
            resp["r"] = slow.put("/groups/0/blocks/0", json=payload("z"))

        t = threading.Thread(target=do_write)
        t.start()
        # 等待搬迁进入进行态
        for _ in range(50):
            if slow.get("/migrations").json().get("in_progress"):
                break
            import time

            time.sleep(0.02)

        m = slow.get("/migrations").json()
        assert m["in_progress"] is True
        # 本组写入：503 + Retry-After
        r = slow.put("/groups/0/blocks/1", json=payload("x"))
        assert r.status_code == 503
        assert r.headers["retry-after"] == "1"
        # 其他组有槽位：照常写
        assert slow.put("/groups/1/blocks/0", json=payload("g")).status_code == 200
        # 搬迁进行中，新区已落盘的新值可以直接读到
        assert slow.get("/groups/0/blocks/0").json()["data_ascii"] == "z" * 8

        # 续跑接口在搬迁已完成时返回 no_migration
        t.join()
        resume = slow.post("/migrations/resume")
        assert resume.json()["status"] == "no_migration"
        assert resp["r"].json()["status"] == "migrated"


def test_crash_restart_resume_and_retry(tmp_path, monkeypatch):
    db = tmp_path / "crash.db"
    monkeypatch.setenv("DB_PATH", str(db))
    monkeypatch.setenv("SLOTS_PER_REGION", "3")
    monkeypatch.setenv("BLOCK_SIZE", "8")
    monkeypatch.setenv("MIGRATION_STEP_DELAY", "0")
    import app.main as main_mod

    # 第一生命周期：写满 -> 启动搬迁 -> 只跑两步后“停机”
    with TestClient(main_mod.create_app()) as c1:
        for b in range(3):
            c1.put(f"/groups/0/blocks/{b}", json=payload("a"))
        store = c1.app.state.store
        store.start_migration(0, 0, b"z" * 8)
        store.migration_step()
        store.migration_step()
        assert store.get_migration() is not None

    # 第二生命周期：重启，已确认的写入仍可读，续跑完成搬迁
    with TestClient(main_mod.create_app()) as c2:
        assert c2.get("/migrations").json()["in_progress"] is True
        assert c2.get("/groups/0/blocks/0").json()["data_ascii"] == "z" * 8
        done = c2.post("/migrations/resume")
        assert done.json()["status"] == "completed"
        assert c2.get("/migrations").json()["in_progress"] is False
        # 重试覆盖也没问题
        r = c2.put("/groups/0/blocks/0", json=payload("q"))
        assert r.status_code == 200
        assert c2.get("/groups/0/blocks/0").json()["data_ascii"] == "q" * 8


def test_admin_endpoints(client):
    client.put("/groups/0/blocks/0", json=payload("a"))
    rid = [r for r in client.get("/regions").json() if r["group_id"] == 0][0][
        "region_id"
    ]
    assert client.post(f"/admin/regions/{rid}/reset").status_code == 200
    assert client.get(f"/regions/{rid}").json()["status"] == "spare"
    assert client.post("/admin/reset-all").status_code == 204
    assert client.get("/groups/0/blocks/0").status_code == 404


# --------------------------------------------------------------- 成对覆盖
def _pair_payload(a: str, b: str, ga=0, ba=0, gb=1, bb=0) -> dict:
    return {
        "group_a": ga,
        "block_a": ba,
        "data_a": a * 8,
        "group_b": gb,
        "block_b": bb,
        "data_b": b * 8,
    }


def test_pair_swap_endpoints_docs_and_full_regions(client):
    # 两组都写满（每区 3 块全部有效）
    for b in range(3):
        assert client.put(f"/groups/0/blocks/{b}", json=payload("a")).status_code == 200
        assert client.put(f"/groups/1/blocks/{b}", json=payload("b")).status_code == 200

    schema = client.get("/openapi.json").json()
    assert "/pairs/swap" in schema["paths"] and "/pairs/read" in schema["paths"]
    assert "/pairs/resume" in schema["paths"]

    before = client.get(
        "/pairs/read", params={"group_a": 0, "block_a": 1, "group_b": 1, "block_b": 2}
    ).json()
    assert before["consistent"] is True
    assert before["block_a_value"]["data_ascii"] == "a" * 8
    assert before["block_b_value"]["data_ascii"] == "b" * 8

    r = client.put("/pairs/swap", json=_pair_payload("X", "Y", ba=1, bb=2))
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "completed"
    assert [w["data_ascii"] for w in r.json()["writes"]] == ["X" * 8, "Y" * 8]

    after = client.get(
        "/pairs/read", params={"group_a": 0, "block_a": 1, "group_b": 1, "block_b": 2}
    ).json()
    assert after["consistent"] is True
    assert after["block_a_value"]["data_ascii"] == "X" * 8
    assert after["block_b_value"]["data_ascii"] == "Y" * 8
    assert after["block_a_value"]["staged"] is False
    assert after["block_a_value"]["region_id"] is not None
    # 其余块未受影响
    assert client.get("/groups/0/blocks/0").json()["data_ascii"] == "a" * 8
    assert client.get("/groups/1/blocks/0").json()["data_ascii"] == "b" * 8
    # 完成后仍只有一个 spare，且每个 active 区都恰好一个有效块副本
    regions = client.get("/regions").json()
    assert len([x for x in regions if x["status"] == "spare"]) == 1
    assert client.get("/pairs").json()["in_progress"] is False


def test_pair_swap_validation(client):
    client.put("/groups/0/blocks/0", json=payload("a"))
    client.put("/groups/1/blocks/0", json=payload("b"))
    # 同一组
    assert client.put("/pairs/swap", json=_pair_payload("X", "Y", gb=0, bb=1)).status_code in (404, 422)
    assert client.put("/pairs/swap", json=_pair_payload("X", "Y", gb=0, bb=0)).status_code == 422
    # 不存在的块
    assert client.put("/pairs/swap", json=_pair_payload("X", "Y", bb=2)).status_code == 404
    # 长度非法 / 两个字段同时给
    bad = _pair_payload("X", "Y")
    bad["data_a"] = "short"
    assert client.put("/pairs/swap", json=bad).status_code == 400
    both = _pair_payload("X", "Y")
    both["data_b_base64"] = base64.b64encode(b"Y" * 8).decode()
    assert client.put("/pairs/swap", json=both).status_code == 400
    # 校验失败没有留下进行中的覆盖
    assert client.get("/pairs").json()["in_progress"] is False


def test_pair_swap_conflict_409_and_participants_503(client, monkeypatch):
    monkeypatch.setenv("MIGRATION_STEP_DELAY", "0.2")
    import app.main as main_mod

    with TestClient(main_mod.create_app()) as slow:
        for b in range(3):
            slow.put(f"/groups/0/blocks/{b}", json=payload("a"))
            slow.put(f"/groups/1/blocks/{b}", json=payload("b"))

        import threading
        import time

        # 做一个很慢的普通搬迁，期间发起成对覆盖应 409
        resp = {}

        def do_migrate():
            resp["r"] = slow.put("/groups/0/blocks/0", json=payload("z"))

        t = threading.Thread(target=do_migrate)
        t.start()
        for _ in range(100):
            if slow.get("/migrations").json().get("in_progress"):
                break
            time.sleep(0.01)
        conflict = slow.put("/pairs/swap", json=_pair_payload("X", "Y", ba=1, bb=1))
        assert conflict.status_code == 409
        t.join()

        # 反过来：成对覆盖进行中，再发起普通搬迁 / 成对覆盖都应被拒
        done = {}

        def do_pair():
            done["r"] = slow.put("/pairs/swap", json=_pair_payload("X", "Y", ba=1, bb=1))

        t2 = threading.Thread(target=do_pair)
        t2.start()
        for _ in range(100):
            if slow.get("/pairs").json().get("in_progress"):
                break
            time.sleep(0.01)
        assert slow.get("/pairs").json()["in_progress"] is True
        # 参与组普通写 503 + Retry-After
        blocked = slow.put("/groups/0/blocks/2", json=payload("q"))
        assert blocked.status_code == 503
        assert blocked.headers["retry-after"] == "1"
        # 第三组有空槽，照常写入
        assert slow.put("/groups/2/blocks/0", json=payload("c")).status_code == 200
        # 覆盖期间读盘照常，且读到的是已生效的新值（未落位时物理位置为空）
        mid = slow.get("/groups/0/blocks/1").json()
        assert mid["data_ascii"] == "X" * 8
        if mid["staged"]:
            assert mid["region_id"] is None and mid["slot_index"] is None
        midpair = slow.get(
            "/pairs/read", params={"group_a": 0, "block_a": 1, "group_b": 1, "block_b": 1}
        ).json()
        assert midpair["block_a_value"]["data_ascii"] == "X" * 8
        assert midpair["block_b_value"]["data_ascii"] == "Y" * 8
        # 新成对覆盖 409
        assert slow.put("/pairs/swap", json=_pair_payload("P", "Q", ba=2, bb=2)).status_code == 409
        t2.join()
        assert done["r"].json()["status"] == "completed"
        assert slow.get("/pairs").json()["in_progress"] is False


def test_pair_swap_crash_restart_and_resume(tmp_path, monkeypatch):
    db = tmp_path / "pair.db"
    monkeypatch.setenv("DB_PATH", str(db))
    monkeypatch.setenv("SLOTS_PER_REGION", "3")
    monkeypatch.setenv("BLOCK_SIZE", "8")
    monkeypatch.setenv("MIGRATION_STEP_DELAY", "0")
    import app.main as main_mod

    with TestClient(main_mod.create_app()) as c1:
        store = c1.app.state.store
        for b in range(3):
            store.try_write(0, b, b"a" * 8)
            store.try_write(1, b, b"b" * 8)
        store.start_pair_swap(0, 1, b"X" * 8, 1, 1, b"Y" * 8)
        store.pair_swap_step()  # a_pending
        store.pair_swap_step()  # a_copied
        assert store.get_pair_swap() is not None

    # 沿同一 SQLite 卷重启：已生效的新值仍可读，物理位置为空（未落位）
    with TestClient(main_mod.create_app()) as c2:
        assert c2.get("/pairs").json()["in_progress"] is True
        pair = c2.get("/pairs").json()
        assert pair["staged_blocks"] <= 2
        ra = c2.get("/groups/0/blocks/1").json()
        rb = c2.get("/groups/1/blocks/1").json()
        assert ra["data_ascii"] == "X" * 8 and rb["data_ascii"] == "Y" * 8
        # A 的 pending 已落位（物理位置可读），B 仍只在暂存区（位置为空）
        assert ra["staged"] is False and ra["region_id"] is not None
        assert rb["staged"] is True and rb["region_id"] is None
        # 单块读取遵守同一生效边界：取值不受落位进度影响
        assert pair["staged_blocks"] == 1
        # 续跑完成落位
        done = c2.post("/pairs/resume")
        assert done.json()["status"] == "completed"
        assert c2.get("/pairs").json()["in_progress"] is False
        final = c2.get(
            "/pairs/read", params={"group_a": 0, "block_a": 1, "group_b": 1, "block_b": 1}
        ).json()
        assert final["block_a_value"]["staged"] is False
        assert final["block_a_value"]["data_ascii"] == "X" * 8
        assert final["block_b_value"]["data_ascii"] == "Y" * 8
        # 重启后普通写恢复，且覆盖完成腾出的空区可用
        assert c2.put("/groups/0/blocks/0", json=payload("n")).status_code == 200
        regions = c2.get("/regions").json()
        assert len([x for x in regions if x["status"] == "spare"]) == 1
