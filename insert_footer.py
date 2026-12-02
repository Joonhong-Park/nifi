import json
import sys
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq


def to_avro_type(dt: pa.DataType, name: str) -> Any:
    """Arrow 타입 → Avro 타입 변환"""
    # 배열: 배열 안의 값 타입으로 변환
    if pa.types.is_list(dt) or pa.types.is_large_list(dt):
        item = to_avro_type(dt.value_type, f"{name}_item")
        return {"type": "array", "items": ["null", item] if dt.value_field.nullable else item}
    # struct: 하위 레코드 (Avro 레코드 이름은 중복 불가 → 경로 기반 이름)
    if pa.types.is_struct(dt):
        return {"type": "record", "name": name,
                "fields": [to_avro_field(f, f"{name}_{f.name}") for f in dt]}
    if pa.types.is_string(dt) or pa.types.is_large_string(dt):
        return "string"
    if pa.types.is_boolean(dt):
        return "boolean"
    if pa.types.is_int8(dt) or pa.types.is_int16(dt) or pa.types.is_int32(dt):
        return "int"
    if pa.types.is_int64(dt):
        return "long"
    if pa.types.is_float32(dt):
        return "float"
    if pa.types.is_float64(dt):
        return "double"
    if pa.types.is_binary(dt):
        return "bytes"
    if pa.types.is_date32(dt):
        return {"type": "int", "logicalType": "date"}
    if pa.types.is_timestamp(dt):
        unit = {"ms": "millis", "us": "micros"}.get(dt.unit)
        if unit is None:
            raise ValueError(f"{name}: 지원하지 않는 timestamp 단위 {dt.unit}")
        # tz 있음 = UTC 기준(isAdjustedToUTC=true), tz 없음 = 로컬 시각
        prefix = "timestamp" if dt.tz else "local-timestamp"
        return {"type": "long", "logicalType": f"{prefix}-{unit}"}
    raise ValueError(f"{name}: 미지원 타입 {dt} (수동 정의 필요)")


def to_avro_field(field: pa.Field, path: str) -> dict:
    """Arrow 필드 → Avro 필드 (nullable이면 [null, T] union)"""
    avro_type = to_avro_type(field.type, path)
    if field.nullable:
        return {"name": field.name, "type": ["null", avro_type], "default": None}
    return {"name": field.name, "type": avro_type}


def main(in_path: str, out_path: str) -> None:
    table = pq.read_table(in_path)

    avro_schema = {
        "type": "record",
        "name": "duckdb_schema",
        "fields": [to_avro_field(f, f.name) for f in table.schema],
    }

    # 기존 메타데이터 유지 + parquet.avro.schema 추가
    metadata = dict(table.schema.metadata or {})
    metadata[b"parquet.avro.schema"] = json.dumps(avro_schema).encode("utf-8")
    table = table.replace_schema_metadata(metadata)

    pq.write_table(table, out_path, compression="snappy")

    print(json.dumps(avro_schema, indent=2))
    print("written:", out_path)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])