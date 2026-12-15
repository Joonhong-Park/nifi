from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import TimestampType

spark = SparkSession.builder.appName("normalize_reg_time_to_kst").getOrCreate()

# ===== 설정 =====
input_path: str = "/path/to/input"  # 원본 parquet 경로
key_col: str = "col1"
reg_time_col: str = "reg_time"

# ===== 1. 원본 로드 =====
df = spark.read.parquet(input_path)

# ===== 2. 보정 대상 timestamp 컬럼 추출 =====
ts_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, TimestampType)]
if reg_time_col not in ts_cols:
    raise ValueError(f"{reg_time_col} 컬럼이 TimestampType이 아님: {df.schema[reg_time_col].dataType}")
print(f"보정 대상 timestamp 컬럼: {ts_cols}")

# ===== 3. reg_time이 2개 이상인 key의 (key, reg_time) 고유 쌍 추출 =====
key_ts = (
    df.where(F.col(key_col).isNotNull() & F.col(reg_time_col).isNotNull())
    .select(key_col, reg_time_col)
    .distinct()
)

multi_keys = (
    key_ts.groupBy(key_col)
    .agg(F.count("*").alias("distinct_cnt"))
    .where(F.col("distinct_cnt") > 1)
    .select(key_col)
)

multi_ts = key_ts.join(multi_keys, on=key_col, how="inner").cache()  # self join 양쪽에서 재사용

# ===== 4. 같은 key 내 정확히 9시간 차이 쌍 매칭 =====
# a.ts + 9h == b.ts 이면 a.ts는 UTC, b.ts는 대응되는 KST 값
a = multi_ts.select(F.col(key_col).alias("_key"), F.col(reg_time_col).alias("_utc_ts"))
b = multi_ts.select(F.col(key_col).alias("_key_b"), F.col(reg_time_col).alias("_kst_ts"))

utc_pairs = a.join(
    F.broadcast(b),
    on=(F.col("_key") == F.col("_key_b")) & ((F.col("_utc_ts") + F.expr("INTERVAL 9 HOURS")) == F.col("_kst_ts")),
    how="inner",
).select("_key", "_utc_ts", "_kst_ts")

# ===== 5. 체인 케이스 제외 (예: 01시, 10시, 19시) =====
# 10시는 01시의 KST 짝이면서 동시에 19시의 UTC 후보 → 판정 불가하므로 보정하지 않음
kst_side = utc_pairs.select(F.col("_key").alias("_k"), F.col("_kst_ts").alias("_t"))

ambiguous = utc_pairs.join(
    kst_side,
    on=(F.col("_key") == F.col("_k")) & (F.col("_utc_ts") == F.col("_t")),
    how="left_semi",
)

target_keys = (
    utc_pairs.join(
        kst_side,
        on=(F.col("_key") == F.col("_k")) & (F.col("_utc_ts") == F.col("_t")),
        how="left_anti",
    )
    .select(
        F.col("_key").alias("_tgt_key"),
        F.col("_utc_ts").alias("_tgt_utc_ts"),
        F.lit(True).alias("_is_utc"),
    )
    .distinct()
    .cache()
)

target_cnt = target_keys.count()
ambiguous_cnt = ambiguous.count()
print(f"보정 대상 (key, utc_ts) 쌍: {target_cnt}, 체인으로 제외된 쌍: {ambiguous_cnt}")
if ambiguous_cnt > 0:
    ambiguous.show(20, truncate=False)

# ===== 6. UTC row 매칭 (보정 대상 쌍은 소수 전제로 broadcast) =====
joined = df.join(
    F.broadcast(target_keys),
    on=(F.col(key_col) == F.col("_tgt_key")) & (F.col(reg_time_col) == F.col("_tgt_utc_ts")),
    how="left",
)

# ===== 7. UTC row의 모든 timestamp 컬럼 +9시간 (컬럼 순서 원본 유지) =====
corrected_df = joined.select(
    *[
        F.when(F.col("_is_utc"), F.col(c) + F.expr("INTERVAL 9 HOURS")).otherwise(F.col(c)).alias(c)
        if c in ts_cols
        else F.col(c)
        for c in df.columns
    ]
)

# ===== 8. 검증 =====
# 보정 후에도 reg_time이 2개 이상 남은 key = 9시간 짝이 없는 값이 섞인 이상 key
remain_keys = (
    corrected_df.where(F.col(key_col).isNotNull() & F.col(reg_time_col).isNotNull())
    .groupBy(key_col)
    .agg(
        F.countDistinct(reg_time_col).alias("distinct_cnt"),
        F.collect_set(reg_time_col).alias("reg_times"),
    )
    .where(F.col("distinct_cnt") > 1)
)
remain_cnt = remain_keys.count()
print(f"보정 후에도 혼재된 key: {remain_cnt}")
if remain_cnt > 0:
    remain_keys.show(20, truncate=False)

# row 수 유지 확인
print(f"row 수 원본: {df.count()}, 보정 후: {corrected_df.count()}")

# 샘플 확인: 보정된 row 일부
(
    joined.where(F.col("_is_utc"))
    .select(
        key_col,
        F.col(reg_time_col).alias("before"),
        (F.col(reg_time_col) + F.expr("INTERVAL 9 HOURS")).alias("after"),
    )
    .show(10, truncate=False)
)

# ===== 9. 정리 (저장 시에는 저장 완료 후 실행) =====
target_keys.unpersist()
multi_ts.unpersist()