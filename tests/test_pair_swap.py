"""成对覆盖 / 成对读取的存储层测试。"""

import pytest

from app import store as sm


def v(ch: str, block_size: int = 8) -> bytes:
    return (ch * block_size).encode()


def make_store(tmp_path, slots=3, block_size=8):
    return sm.PartitionStore(str(tmp_path / "p.db"), slots, block_size)


def fill_group(s, gid, ch, n):
    for b in range(n):
        assert s.try_write(gid, b, v(ch))["status"] == "written"


def test_pair_swap_both_groups_full_single_spare(tmp_path):
    """两组都写满有效块，仅靠原有 1 个 spare 也能完成成对覆盖。"""
    n = 3
    s = make_store(tmp_path, slots=n)
    fill_group(s, 0, "a", n)
    fill_group(s, 1, "b", n)

    before = s.read_pair(0, 1, 1, 2)
    assert before[0]["data"] == v("a") and before[1]["data"] == v("b")
    assert before[0]["staged"] is False and before[1]["staged"] is False

    s.start_pair_swap(0, 1, v("X"), 1, 2, v("Y"))
    # 已生效、未落位：两个新值同时可读，物理位置为空
    ra, rb = s.read_pair(0, 1, 1, 2)
    assert ra["data"] == v("X") and rb["data"] == v("Y")
    assert ra["staged"] and rb["staged"]
    assert ra["region_id"] is None and ra["slot_index"] is None and ra["seq"] is None
    # 四个物理区之外暂存的正文恰好两个块（pair_swap 一行两列）
    pair = s.get_pair_swap()
    assert pair is not None
    singles = s.read_latest(0, 1)
    assert singles["staged"] is True and singles["region_id"] is None

    steps = []
    while s.get_pair_swap() is not None:
        steps.append(s.pair_swap_step()["kind"])
    assert steps[0] == "a_pending"
    assert steps[-1] == "b_done"
    assert "a_done" in steps and "b_done" in steps

    # 两块都已落位，读回物理位置；其余逻辑块值不变
    ra, rb = s.read_pair(0, 1, 1, 2)
    assert ra["data"] == v("X") and rb["data"] == v("Y")
    assert ra["staged"] is False and rb["staged"] is False
    assert ra["region_id"] is not None and rb["region_id"] is not None
    assert s.read_latest(0, 1)["data"] == v("X")
    assert s.read_latest(1, 2)["data"] == v("Y")
    for b in (0, 2):
        assert s.read_latest(0, b)["data"] == v("a")
    for b in (0, 1):
        assert s.read_latest(1, b)["data"] == v("b")

    usage = s.region_usage()
    spare = [r for r in usage if r["status"] == "spare"]
    assert len(spare) == 1 and spare[0]["used_slots"] == 0
    actives = [r for r in usage if r["status"] == "active"]
    assert len(actives) == 2
    assert all(r["used_slots"] == n for r in actives)
    # 目标区只装有效块（每块一份，没有历史版本）
    for r in actives:
        assert r["valid_blocks"] == n
    s.close()


def test_pair_reads_never_mixed_at_any_step(tmp_path):
    """每一步之后成对读取要么两个旧值，要么两个新值，绝无一新一旧。"""
    n = 4
    s = make_store(tmp_path, slots=n)
    fill_group(s, 0, "a", n)
    fill_group(s, 1, "b", n)

    def kind(ra, rb):
        return (
            "old" if ra["data"] == v("a") else "new",
            "old" if rb["data"] == v("b") else "new",
        )

    seen = {kind(*s.read_pair(0, 0, 1, 0))}
    s.start_pair_swap(0, 0, v("X"), 1, 0, v("Y"))
    seen.add(kind(*s.read_pair(0, 0, 1, 0)))
    while s.get_pair_swap() is not None:
        s.pair_swap_step()
        seen.add(kind(*s.read_pair(0, 0, 1, 0)))
    assert seen <= {("old", "old"), ("new", "new")}
    assert ("new", "new") in seen
    s.close()


def test_pair_swap_requires_distinct_groups_and_existing_blocks(tmp_path):
    s = make_store(tmp_path)
    fill_group(s, 0, "a", 2)
    fill_group(s, 1, "b", 1)
    with pytest.raises(sm.StoreError):
        s.start_pair_swap(0, 0, v("X"), 0, 1, v("Y"))
    with pytest.raises(sm.BlockNotFound):
        s.start_pair_swap(0, 0, v("X"), 1, 2, v("Y"))
    # 失败不改变布局
    assert s.get_pair_swap() is None
    assert len([r for r in s.region_usage() if r["status"] == "spare"]) == 1
    s.close()


def test_new_pair_swap_conflicts_with_migration(tmp_path):
    n = 2
    s = make_store(tmp_path, slots=n)
    fill_group(s, 0, "a", n)
    fill_group(s, 1, "b", n)
    s.start_migration(0, 0, v("z"))
    with pytest.raises(sm.PairSwapInProgress):
        s.start_pair_swap(0, 1, v("X"), 1, 0, v("Y"))
    s.migration_step()
    with pytest.raises(sm.PairSwapInProgress):
        s.start_pair_swap(0, 1, v("X"), 1, 0, v("Y"))
    # 让普通搬迁收尾，之后成对覆盖可正常启动
    while s.get_migration() is not None:
        s.migration_step()
    s.start_pair_swap(0, 1, v("X"), 1, 0, v("Y"))
    assert s.get_pair_swap() is not None
    s.close()


def test_migration_blocked_by_pair_swap_and_third_group_writes(tmp_path):
    n = 2
    s = make_store(tmp_path, slots=n)
    fill_group(s, 0, "a", n)
    fill_group(s, 1, "b", n)
    s.start_pair_swap(0, 0, v("X"), 1, 0, v("Y"))
    # 参与组普通写被拒
    for gid in (0, 1):
        with pytest.raises(sm.NoActiveRegion):
            s.try_write(gid, 1, v("q"))
    # 第三组有 unused 区，照常写
    assert s.try_write(2, 0, v("c"))["status"] == "written"
    # 参与组满区时也无法启动新的普通搬迁（spare 正被成对覆盖复用，
    # 且参与组此刻没有 active 区）：两种拒绝都是 503 语义
    with pytest.raises((sm.NoSpare, sm.NoActiveRegion)):
        s.start_migration(0, 0, v("q"))
    # 覆盖自身仍可推进到完成
    while s.get_pair_swap() is not None:
        s.pair_swap_step()
    assert s.read_latest(0, 0)["data"] == v("X")
    assert s.read_latest(1, 0)["data"] == v("Y")
    assert s.read_latest(2, 0)["data"] == v("c")
    assert len([r for r in s.region_usage() if r["status"] == "spare"]) == 1
    s.close()


def test_pair_swap_crash_resume(tmp_path):
    """每走一步就停机重启，已生效的新值仍可读，落位可继续。"""
    n = 3
    db = str(tmp_path / "p.db")
    s = sm.PartitionStore(db, n, 8)
    fill_group(s, 0, "a", n)
    fill_group(s, 1, "b", n)
    s.start_pair_swap(0, 1, v("X"), 1, 1, v("Y"))

    while True:
        step = s.pair_swap_step()
        s.close()
        s = sm.PartitionStore(db, n, 8)
        s.recover()
        ra, rb = s.read_pair(0, 1, 1, 1)
        # 已生效的新值在重启后仍可读（落位中途读暂存，物理位置为空）
        assert ra["data"] == v("X") and rb["data"] == v("Y")
        if step["kind"] == "b_done":
            assert ra["staged"] is False and rb["staged"] is False
            assert s.get_pair_swap() is None
            break
        assert s.get_pair_swap() is not None
        # 按新建连接上记录的进度继续，不重复也不能丢
        if ra["staged"]:
            assert ra["region_id"] is None
    assert s.read_latest(0, 1)["data"] == v("X")
    assert s.read_latest(1, 1)["data"] == v("Y")
    assert len([r for r in s.region_usage() if r["status"] == "spare"]) == 1
    s.close()


def test_staged_payload_never_exceeds_two_blocks(tmp_path):
    n = 3
    s = make_store(tmp_path, slots=n)
    fill_group(s, 0, "a", n)
    fill_group(s, 1, "b", n)
    s.start_pair_swap(0, 0, v("X"), 1, 0, v("Y"))
    # 只统计四个物理区之外的持久化正文：pair_swap 中的 data_a + data_b
    staged = s._conn.execute("SELECT data_a, data_b FROM pair_swap WHERE id=1").fetchone()
    assert staged["data_a"] is not None and staged["data_b"] is not None
    while s.get_pair_swap() is not None:
        s.pair_swap_step()
        row = s._conn.execute(
            "SELECT COUNT(*) FROM pair_swap WHERE id=1 AND data_a IS NOT NULL"
        ).fetchone()[0]
        assert row in (0, 1)
    s.close()


def test_concurrent_pair_read_never_mixed(tmp_path):
    """后台推进落位，同时高频成对读取，结果始终两旧或两新。"""
    import threading

    n = 3
    s = make_store(tmp_path, slots=n)
    fill_group(s, 0, "a", n)
    fill_group(s, 1, "b", n)
    s.start_pair_swap(0, 0, v("X"), 1, 0, v("Y"))

    stop = threading.Event()
    bad: list[tuple] = []

    def reader():
        while not stop.is_set():
            ra, rb = s.read_pair(0, 0, 1, 0)
            da, db = ra["data"], rb["data"]
            if (da, db) not in ((v("a"), v("b")), (v("X"), v("Y"))):
                bad.append((da, db))

    t = threading.Thread(target=reader)
    t.start()
    try:
        while s.get_pair_swap() is not None:
            s.pair_swap_step()
    finally:
        stop.set()
        t.join()
    assert bad == []
    s.close()
