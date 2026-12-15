from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import TimestampType

spark = SparkSession.builder.appName("normalize_reg_time_to_kst").getOrCreate()

# ===== 설정 =====
input_path: str = "/path/to/input"  # 원본 parquet 경로
key_col: str = "col1"
reg_time_col: str = "reg_time"
kst_offset_micros: int = 9 * 3600 * 1_000_000  # 9시간 (마이크로초)

# ===== 1. 원본 로드 =====
df = spark.read.parquet(input_path)

# ===== 2. 보정 대상 timestamp 컬럼 추출 =====
ts_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, TimestampType)]
if reg_time_col not in ts_cols:
    raise ValueError(f"{reg_time_col} 컬럼이 TimestampType이 아님: {df.schema[reg_time_col].dataType}")
print(f"보정 대상 timestamp 컬럼: {ts_cols}")

# ===== 3. key별 reg_time 분포 집계 (2개 이상인 key만) =====
key_stats = (
    df.where(F.col(key_col).isNotNull() & F.col(reg_time_col).isNotNull())
    .groupBy(key_col)
    .agg(
        F.countDistinct(reg_time_col).alias("distinct_cnt"),
        F.min(reg_time_col).alias("min_ts"),
        F.max(reg_time_col).alias("max_ts"),
    )
    .where(F.col("distinct_cnt") > 1)
    .withColumn("diff_micros", F.expr("unix_micros(max_ts) - unix_micros(min_ts)"))
    .cache()  # 보정 대상 / 이상 목록 두 곳에서 재사용
)

is_target = (F.col("distinct_cnt") == 2) & (F.col("diff_micros") == kst_offset_micros)

# ===== 4. 보정 대상 key / 이상 key 분리 =====
# 보정 대상: (key, UTC로 판정된 reg_time) 쌍
target_keys = key_stats.where(is_target).select(
    F.col(key_col).alias("_tgt_key"),
    F.col("min_ts").alias("_tgt_utc_ts"),
    F.lit(True).alias("_is_utc"),
)

# 이상 데이터: 3개 이상이거나 차이가 9시간이 아닌 key (보정하지 않음)
anomaly_keys = key_stats.where(~is_target)

target_cnt = target_keys.count()
anomaly_cnt = anomaly_keys.count()
print(f"보정 대상 key: {target_cnt}, 이상 key: {anomaly_cnt}")
if anomaly_cnt > 0:
    anomaly_keys.show(20, truncate=False)

# ===== 5. UTC row 매칭 (혼재 key는 소수 전제로 broadcast) =====
joined = df.join(
    F.broadcast(target_keys),
    on=(F.col(key_col) == F.col("_tgt_key")) & (F.col(reg_time_col) == F.col("_tgt_utc_ts")),
    how="left",
)

# ===== 6. UTC row의 모든 timestamp 컬럼 +9시간 (컬럼 순서 원본 유지) =====
corrected_df = joined.select(
    *[
        F.when(F.col("_is_utc"), F.col(c) + F.expr("INTERVAL 9 HOURS")).otherwise(F.col(c)).alias(c)
        if c in ts_cols
        else F.col(c)
        for c in df.columns
    ]
)

# ===== 7. 검증 =====
# 보정 후에도 reg_time이 2개 이상인 key 수 == 이상 key 수여야 함
remain_cnt = (
    corrected_df.groupBy(key_col)
    .agg(F.countDistinct(reg_time_col).alias("cnt"))
    .where("cnt > 1")
    .count()
)
print(f"보정 후 혼재 key: {remain_cnt} (기대값: {anomaly_cnt})")

# row 수 유지 확인 (dedup 하지 않으므로 동일해야 함)
src_cnt = df.count()
dst_cnt = corrected_df.count()
print(f"row 수 원본: {src_cnt}, 보정 후: {dst_cnt}")

# 샘플 확인: 보정된 row 일부
(
    joined.where(F.col("_is_utc"))
    .select(key_col, F.col(reg_time_col).alias("before"), (F.col(reg_time_col) + F.expr("INTERVAL 9 HOURS")).alias("after"))
    .show(10, truncate=False)
)

# ===== 8. 정리 =====
key_stats.unpersist()