"""请求 / 响应模型。"""

from __future__ import annotations

import base64

from pydantic import BaseModel, Field


class WriteRequest(BaseModel):
    """定长数据写入。

    ``data`` 为原始字符串（按 UTF-8 编码，字节数须恰好等于 BLOCK_SIZE）；
    若内容含二进制或不可打印字符，可改用 ``data_base64``。两者只能给一个。
    """

    data: str | None = Field(default=None, description="原始字符串，UTF-8 编码后长度须等于 BLOCK_SIZE")
    data_base64: str | None = Field(default=None, description="base64 编码的定长数据，解码后长度须等于 BLOCK_SIZE")

    def decode(self, block_size: int) -> bytes:
        if (self.data is None) == (self.data_base64 is None):
            raise ValueError("data 与 data_base64 必须且只能提供一个")
        if self.data is not None:
            return self.data.encode("utf-8")
        try:
            return base64.b64decode(self.data_base64, validate=True)
        except Exception as exc:  # pragma: no cover - 透传给 400
            raise ValueError("data_base64 不是合法 base64") from exc


class BlockResponse(BaseModel):
    group_id: int
    block_id: int
    seq: int | None = Field(
        default=None, description="记录序列号；已生效但尚未落位（暂存）时为空"
    )
    region_id: int | None = Field(
        default=None, description="物理区号；已生效但尚未落位（暂存）时为空"
    )
    slot_index: int | None = Field(
        default=None, description="物理槽号；已生效但尚未落位（暂存）时为空"
    )
    staged: bool = Field(
        default=False,
        description="true 表示值已生效、可读，但正文仍在持久化暂存区，尚未落位",
    )
    length: int
    data_ascii: str = Field(description="可打印部分的 ASCII 表示，不可打印字节以 . 代替")
    data_base64: str


class PairReadResponse(BaseModel):
    """一次成对读取：两个块的取值来自同一个读快照。"""

    group_a: int
    block_a: int
    group_b: int
    block_b: int
    block_a_value: BlockResponse | None
    block_b_value: BlockResponse | None
    consistent: bool = Field(
        description="两个块都读到（True）或都缺失（False），不会出现一新一旧"
    )
    pair_id: str | None = Field(
        default=None,
        description="若两个块属于同一次成对覆盖，则为该覆盖的标识；否则为空",
    )


class PairWriteRequest(BaseModel):
    """成对覆盖请求：两个不同已有块，各给一个新值。"""

    group_a: int
    block_a: int
    data_a: str | None = None
    data_a_base64: str | None = None
    group_b: int
    block_b: int
    data_b: str | None = None
    data_b_base64: str | None = None

    @staticmethod
    def _decode_one(
        text: str | None, text_b64: str | None, label: str, block_size: int
    ) -> bytes:
        if (text is None) == (text_b64 is None):
            raise ValueError(f"{label} 与 {label}_base64 必须且只能提供一个")
        if text is not None:
            return text.encode("utf-8")
        try:
            return base64.b64decode(text_b64, validate=True)
        except Exception as exc:  # pragma: no cover - 透传给 400
            raise ValueError(f"{label}_base64 不是合法 base64") from exc

    def decode(self, block_size: int) -> tuple[bytes, bytes]:
        return (
            self._decode_one(self.data_a, self.data_a_base64, "data_a", block_size),
            self._decode_one(self.data_b, self.data_b_base64, "data_b", block_size),
        )


class PairSwapResponse(BaseModel):
    in_progress: bool
    group_a: int | None = None
    block_a: int | None = None
    group_b: int | None = None
    block_b: int | None = None
    phase: str | None = None
    src_a_region_id: int | None = None
    dst_a_region_id: int | None = None
    src_b_region_id: int | None = None
    dst_b_region_id: int | None = None
    rotate_a: int | None = None
    rotate_b: int | None = None
    staged_blocks: int | None = Field(
        default=None, description="四个物理区之外的持久化暂存正文块数（最多 2）"
    )
    last_step: str | None = None


class PairSwapCompleted(BaseModel):
    """成对覆盖只有走到这一步（两块落位 + 腾出一个空区）才返回成功。"""

    status: str = Field(description="固定为 completed")
    detail: str
    pair_id: str | None = Field(
        default=None, description="刚完成覆盖的标识；完成后不再保留"
    )
    writes: list[BlockResponse]
    last_step: dict | None = None


class RegionResponse(BaseModel):
    region_id: int
    status: str
    group_id: int | None
    used_slots: int
    total_slots: int
    free_slots: int
    valid_blocks: int


class SlotRecord(BaseModel):
    seq: int
    slot_index: int
    group_id: int
    block_id: int
    data_base64: str


class RegionDetailResponse(RegionResponse):
    records: list[SlotRecord]


class MigrationResponse(BaseModel):
    in_progress: bool
    src_region_id: int | None = None
    dst_region_id: int | None = None
    group_id: int | None = None
    pending_block_id: int | None = None
    pending_applied: bool | None = None
    last_copied_block_id: int | None = None
    dst_used_slots: int | None = None
    src_distinct_blocks: int | None = None
    last_step: dict | None = None


class ConfigResponse(BaseModel):
    regions: int
    groups: int
    slots_per_region: int
    block_size: int
