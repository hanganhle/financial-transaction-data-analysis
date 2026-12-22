import os
import sys
import csv
import time
import argparse
import statistics
import hashlib
import platform

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark import StorageLevel


APP_NAME = "SparkAnalysis"

N_REPEATS = 3

DEFAULT_SHUFFLE_PARTITIONS = 200

CACHE_STORAGE_LEVEL = StorageLevel.MEMORY_AND_DISK

EXPERIMENT_SCALES = [
    (25, "HI-Small_25.csv", 1269586),
    (50, "HI-Small_50.csv", 2539172),
    (100, "HI-Small_Trans.csv", 5078345)
]

EXPERIMENT_CONFIGS = [
    ("C0", 200, False),
    ("C1", 2, False),
    ("C2", 4, False),
    ("C3", 8, False),
    ("C4", 200, True),
    ("C5", 8, True)
]

EXPECTED_COLUMNS = [
    "timestamp",
    "from_bank",
    "from_account",
    "to_bank",
    "to_account",
    "amount_received",
    "receiving_currency",
    "amount_paid",
    "payment_currency",
    "payment_format",
    "is_laundering"
]
def parse_args():

    parser = argparse.ArgumentParser(
        description="BFF4030 RT02 - Benchmark PySpark"
    )

    parser.add_argument(
        "--input",
        required=True,
        help="Thu muc chua du lieu CSV"
    )

    parser.add_argument(
        "--output",
        required=True,
        help="Thu muc luu ket qua"
    )

    return parser.parse_args()


def create_spark():

    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config(
            "spark.sql.shuffle.partitions",
            str(DEFAULT_SHUFFLE_PARTITIONS)
        )
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    log_manager = spark._jvm.org.apache.log4j.LogManager

    log_manager.getLogger(
        "org.apache.spark.sql.catalyst.csv.CSVHeaderChecker"
    ).setLevel(
        spark._jvm.org.apache.log4j.Level.ERROR
    )

    return spark


def print_environment(spark):

    print("\n========== MOI TRUONG THUC NGHIEM ==========")

    print("Application:", spark.sparkContext.appName)
    print("Python:", platform.python_version())
    print("Spark:", spark.version)
    print("Operating System:", platform.platform())
    print("CPU:", os.cpu_count())
    print("Spark Master:", spark.sparkContext.master)

    print(
        "Default Parallelism:",
        spark.sparkContext.defaultParallelism
    )

    print(
        "Driver Memory:",
        spark.sparkContext.getConf().get(
            "spark.driver.memory",
            "Not configured"
        )
    )

    print(
        "Shuffle Partitions:",
        spark.conf.get("spark.sql.shuffle.partitions")
    )

    print(
        "AQE:",
        spark.conf.get("spark.sql.adaptive.enabled")
    )

    print("Cache Storage Level:", CACHE_STORAGE_LEVEL)

    print("Repeats:", N_REPEATS)

    assert spark.range(1000).count() == 1000

    print("PASS: Khoi tao SparkSession thanh cong.")
RAW_SCHEMA = T.StructType([
    T.StructField(column, T.StringType(), True)
    for column in EXPECTED_COLUMNS
])


def read_data(spark, input_path, expected_rows):

    print("\n========== DOC DU LIEU ==========")

    assert input_path.is_file(), (
        f"Khong tim thay file: {input_path}"
    )

    file_size = input_path.stat().st_size

    print("File:", input_path)
    print("Dung luong (bytes):", file_size)
    print("Dung luong (MB):", round(file_size / 1e6, 2))

    with open(input_path, "r", encoding="utf-8-sig") as f:

        raw_header = next(csv.reader(f))

    expected_header = [
        "Timestamp",
        "From Bank",
        "Account",
        "To Bank",
        "Account",
        "Amount Received",
        "Receiving Currency",
        "Amount Paid",
        "Payment Currency",
        "Payment Format",
        "Is Laundering"
    ]

    assert raw_header == expected_header, (
        "Header khong dung cau truc du lieu goc."
    )

    df_raw = (
        spark.read
        .option("header", "true")
        .option("enforceSchema", "true")
        .option("mode", "FAILFAST")
        .schema(RAW_SCHEMA)
        .csv(str(input_path))
    )

    raw_count = df_raw.count()

    print("So dong du lieu:", f"{raw_count:,}")
    print("So cot du lieu:", len(df_raw.columns))
    print("So dong ky vong:", f"{expected_rows:,}")

    print(
        "Input Partitions:",
        df_raw.rdd.getNumPartitions()
    )

    assert df_raw.columns == EXPECTED_COLUMNS
    assert len(df_raw.columns) == 11
    assert raw_count == expected_rows

    print("PASS: Du lieu dau vao hop le.")

    return df_raw, raw_count
def clean_data(df_raw, raw_count):

    print("\n========== LAM SACH DU LIEU ==========")

    audit_records = []

    def record_audit(step, before, after):

        removed = before - after

        removed_pct = (
            removed / before * 100
            if before > 0 else 0.0
        )

        audit_records.append({
            "step": step,
            "rows_before": before,
            "rows_after": after,
            "rows_removed": removed,
            "removed_pct": round(removed_pct, 6)
        })

        print(
            f"{step}: "
            f"Before={before:,}, "
            f"After={after:,}, "
            f"Removed={removed:,}, "
            f"Rate={removed_pct:.6f}%"
        )

        assert after <= before

    record_audit("S0_Raw", raw_count, raw_count)

    # S1: Chuan hoa chuoi

    df_step1 = df_raw.select([
        F.trim(F.col(c)).alias(c)
        for c in EXPECTED_COLUMNS
    ])

    n_step1 = df_step1.count()

    record_audit(
        "S1_Trim",
        raw_count,
        n_step1
    )

    # S2: Xu ly gia tri rong va NULL

    df_step2 = df_step1.select([
        F.when(
            F.col(c) == "",
            F.lit(None)
        ).otherwise(F.col(c)).alias(c)
        for c in EXPECTED_COLUMNS
    ]).dropna(subset=EXPECTED_COLUMNS)

    n_step2 = df_step2.count()

    record_audit(
        "S2_Missing",
        n_step1,
        n_step2
    )

    # S3: Chuyen doi kieu du lieu

    df_typed = (
        df_step2
        .withColumn(
            "timestamp_typed",
            F.try_to_timestamp(
                F.col("timestamp"),
                F.lit("yyyy/MM/dd HH:mm")
            )
        )
        .withColumn(
            "amount_received_typed",
            F.expr(
                "try_cast(amount_received AS DECIMAL(28,8))"
            )
        )
        .withColumn(
            "amount_paid_typed",
            F.expr(
                "try_cast(amount_paid AS DECIMAL(28,8))"
            )
        )
        .withColumn(
            "is_laundering_typed",
            F.expr(
                "try_cast(is_laundering AS INT)"
            )
        )
    )

    conversion_columns = [
        "timestamp_typed",
        "amount_received_typed",
        "amount_paid_typed",
        "is_laundering_typed"
    ]

    conversion_errors = df_typed.agg(*[
        F.count(
            F.when(F.col(c).isNull(), 1)
        ).alias(c)
        for c in conversion_columns
    ]).first().asDict()

    print("Loi chuyen doi kieu:", conversion_errors)

    df_step3 = (
        df_typed
        .dropna(subset=conversion_columns)
        .drop(
            "timestamp",
            "amount_received",
            "amount_paid",
            "is_laundering"
        )
        .withColumnRenamed(
            "timestamp_typed",
            "timestamp"
        )
        .withColumnRenamed(
            "amount_received_typed",
            "amount_received"
        )
        .withColumnRenamed(
            "amount_paid_typed",
            "amount_paid"
        )
        .withColumnRenamed(
            "is_laundering_typed",
            "is_laundering"
        )
        .select(*EXPECTED_COLUMNS)
    )

    n_step3 = df_step3.count()

    record_audit(
        "S3_DataType",
        n_step2,
        n_step3
    )

    # S4: Kiem tra so tien giao dich

    df_step4 = df_step3.filter(
        (F.col("amount_received") >= 0)
        & (F.col("amount_paid") >= 0)
    )

    n_step4 = df_step4.count()

    record_audit(
        "S4_Amount",
        n_step3,
        n_step4
    )

    # S5: Kiem tra nhan Is Laundering

    df_step5 = df_step4.filter(
        F.col("is_laundering").isin(0, 1)
    )

    n_step5 = df_step5.count()

    record_audit(
        "S5_Label",
        n_step4,
        n_step5
    )

    # S6: Kiem tra ban ghi trung lap

    distinct_count = df_step5.distinct().count()

    duplicate_count = n_step5 - distinct_count

    duplicate_pct = (
        duplicate_count / n_step5 * 100
        if n_step5 > 0 else 0.0
    )

    print("So ban ghi trung lap:", duplicate_count)

    print(
        "Ty le trung lap (%):",
        round(duplicate_pct, 6)
    )

    print(
        "Chinh sach: Giu lai ban ghi trung lap "
        "vi khong co Transaction ID duy nhat."
    )

    df_clean = df_step5

    clean_count = n_step5

    record_audit(
        "S6_Duplicate_Keep",
        n_step5,
        clean_count
    )

    # Kiem chung sau lam sach

    invalid_condition = (
        (F.col("amount_received") < 0)
        | (F.col("amount_paid") < 0)
        | (~F.col("is_laundering").isin(0, 1))
    )

    for c in EXPECTED_COLUMNS:

        invalid_condition = (
            invalid_condition
            | F.col(c).isNull()
        )

    invalid_count = df_clean.filter(
        invalid_condition
    ).count()

    total_removed = raw_count - clean_count

    retention_pct = (
        clean_count / raw_count * 100
        if raw_count > 0 else 0.0
    )

    assert df_clean.columns == EXPECTED_COLUMNS

    assert len(df_clean.columns) == 11

    assert clean_count > 0

    assert invalid_count == 0

    assert sum(
        r["rows_removed"]
        for r in audit_records
    ) == total_removed

    print("\n========== KIEM TRA SAU LAM SACH ==========")

    print("So dong ban dau:", f"{raw_count:,}")

    print("So dong sau lam sach:", f"{clean_count:,}")

    print("Tong so dong bi loai:", f"{total_removed:,}")

    print("Ty le giu lai (%):", round(retention_pct, 6))

    print("So ban ghi khong hop le:", invalid_count)

    print("So cot sau lam sach:", len(df_clean.columns))

    print("PASS: Hoan thanh lam sach du lieu.")

    return df_clean, clean_count, audit_records
def build_features(df_clean, clean_count):

    print("\n========== XAY DUNG DAC TRUNG ==========")

    df_features = (
        df_clean
        .withColumn(
            "transaction_date",
            F.to_date(F.col("timestamp"))
        )
        .withColumn(
            "transaction_hour",
            F.hour(F.col("timestamp"))
        )
        .withColumn(
            "is_interbank",
            F.when(
                F.col("from_bank") != F.col("to_bank"),
                1
            ).otherwise(0)
        )
        .withColumn(
            "is_same_currency",
            F.when(
                F.col("payment_currency")
                == F.col("receiving_currency"),
                1
            ).otherwise(0)
        )
    )

    invalid_feature_condition = (
        F.col("transaction_date").isNull()
        | F.col("transaction_hour").isNull()
        | (~F.col("transaction_hour").between(0, 23))
        | F.col("is_interbank").isNull()
        | (~F.col("is_interbank").isin(0, 1))
        | F.col("is_same_currency").isNull()
        | (~F.col("is_same_currency").isin(0, 1))
    )

    feature_summary = df_features.agg(

        F.count("*").alias("feature_count"),

        F.min("transaction_date").alias("min_date"),

        F.max("transaction_date").alias("max_date"),

        F.countDistinct(
            "transaction_date"
        ).alias("number_of_days"),

        F.min("transaction_hour").alias("min_hour"),

        F.max("transaction_hour").alias("max_hour"),

        F.sum(
            F.when(F.col("is_interbank") == 0, 1)
            .otherwise(0)
        ).alias("internal_count"),

        F.sum(
            F.when(F.col("is_interbank") == 1, 1)
            .otherwise(0)
        ).alias("interbank_count"),

        F.sum(
            F.when(F.col("is_same_currency") == 1, 1)
            .otherwise(0)
        ).alias("same_currency_count"),

        F.sum(
            F.when(F.col("is_same_currency") == 0, 1)
            .otherwise(0)
        ).alias("different_currency_count"),

        F.sum(
            F.when(invalid_feature_condition, 1)
            .otherwise(0)
        ).alias("invalid_features")

    ).first().asDict()

    feature_count = feature_summary["feature_count"]

    feature_columns = len(df_features.columns)

    print("So dong truoc Feature Engineering:",
          f"{clean_count:,}")

    print("So dong sau Feature Engineering:",
          f"{feature_count:,}")

    print("So cot ban dau:", len(df_clean.columns))

    print("So cot sau Feature Engineering:",
          feature_columns)

    print("\n========== THONG KE DAC TRUNG ==========")

    for key, value in feature_summary.items():

        print(f"{key}: {value}")

    print("\n========== TY TRONG GIAO DICH ==========")

    for key in [
        "internal_count",
        "interbank_count",
        "same_currency_count",
        "different_currency_count"
    ]:

        percentage = (
            feature_summary[key] / feature_count * 100
        )

        print(f"{key}: {percentage:.2f}%")

    assert feature_count == clean_count

    assert feature_columns == 15

    assert feature_summary["invalid_features"] == 0

    assert (
        feature_summary["internal_count"]
        + feature_summary["interbank_count"]
        == feature_count
    )

    assert (
        feature_summary["same_currency_count"]
        + feature_summary["different_currency_count"]
        == feature_count
    )

    print("PASS: Hoan thanh xay dung dac trung.")

    return df_features, feature_count, feature_summary
def build_workloads(df):

    w1 = df.groupBy(
        "from_bank",
        "payment_currency"
    ).agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_paid").alias("total_amount_paid")
    )

    w2 = df.groupBy(
        "transaction_date",
        "transaction_hour",
        "payment_currency"
    ).agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_paid").alias("total_amount_paid")
    )

    w3 = df.groupBy(
        "payment_format",
        "is_interbank",
        "is_same_currency"
    ).agg(
        F.count("*").alias("transaction_count")
    )

    return {
        "W1": w1,
        "W2": w2,
        "W3": w3
    }
def execute_workloads(df):

    workloads = build_workloads(df)

    workload_times = {}
    workload_results = {}

    for name, workload in workloads.items():

        start_time = time.perf_counter()

        rows = workload.collect()

        elapsed_time = time.perf_counter() - start_time

        workload_times[name] = elapsed_time

        workload_results[name] = {
            "group_count": len(rows),
            "transaction_count": sum(
                row["transaction_count"]
                for row in rows
            ),
            "rows": rows
        }

    return workload_times, workload_results


def create_result_signature(result):

    digest = hashlib.sha256()

    sorted_rows = sorted(
        tuple(row) for row in result["rows"]
    )

    for row in sorted_rows:

        digest.update(
            repr(row).encode("utf-8")
        )

        digest.update(b"\n")

    return {
        "group_count": result["group_count"],
        "transaction_count": result["transaction_count"],
        "signature": digest.hexdigest()
    }


def run_benchmark(
    spark,
    df,
    feature_count,
    config_id,
    shuffle_partitions,
    use_cache,
    repeat,
    scale,
    is_warmup=False
):

    spark.catalog.clearCache()

    spark.conf.set(
        "spark.sql.shuffle.partitions",
        str(shuffle_partitions)
    )

    assert not df.is_cached

    working_df = df

    cache_time = 0.0

    try:

        start_total = time.perf_counter()

        if use_cache:

            start_cache = time.perf_counter()

            working_df = df.persist(
                CACHE_STORAGE_LEVEL
            )

            cached_rows = working_df.count()

            assert cached_rows == feature_count

            cache_time = (
                time.perf_counter() - start_cache
            )

        workload_times, workload_results = (
            execute_workloads(working_df)
        )

        total_time = (
            time.perf_counter() - start_total
        )

        # Kiem chung ngoai khoang thoi gian do

        result_signatures = {}

        for name, result in workload_results.items():

            assert (
                result["transaction_count"]
                == feature_count
            )

            result_signatures[name] = (
                create_result_signature(result)
            )

        record = {
            "scale_pct": scale,
            "config_id": config_id,
            "repeat": repeat,
            "shuffle_partitions": shuffle_partitions,
            "use_cache": use_cache,
            "cache_time": cache_time,
            "w1_time": workload_times["W1"],
            "w2_time": workload_times["W2"],
            "w3_time": workload_times["W3"],
            "total_time": total_time
        }

        print("\n========== KET QUA BENCHMARK ==========")

        print(
            "Loai chay:",
            "Warm-up" if is_warmup else "Benchmark"
        )

        print("Quy mo:", scale, "%")
        print("Cau hinh:", config_id)
        print("Lan lap:", repeat)
        print("Shuffle Partitions:", shuffle_partitions)
        print("Cache:", use_cache)

        print(f"Cache Time: {cache_time:.4f} giay")

        print(f"W1 Time: {workload_times['W1']:.4f} giay")

        print(f"W2 Time: {workload_times['W2']:.4f} giay")

        print(f"W3 Time: {workload_times['W3']:.4f} giay")

        print(f"Total Time: {total_time:.4f} giay")

        for name, result in result_signatures.items():

            print(
                f"{name}: "
                f"{result['group_count']:,} nhom, "
                f"{result['transaction_count']:,} giao dich"
            )

            print(
                f"{name} SHA256: "
                f"{result['signature']}"
            )

        print(
            "PASS: Tong so giao dich "
            "cua cac Workload nhat quan."
        )

        del workload_results

        return record, result_signatures

    finally:

        try:

            if use_cache:

                working_df.unpersist(blocking=True)

            spark.catalog.clearCache()

            spark.conf.set(
                "spark.sql.shuffle.partitions",
                str(DEFAULT_SHUFFLE_PARTITIONS)
            )

        except Exception as cleanup_error:

            print(
                "WARNING: Loi giai phong tai nguyen:",
                repr(cleanup_error),
                file=sys.stderr
            )
def run_experiments(spark, input_dir, output_dir):

    benchmark_records = []
    validation_records = []
    audit_records_all = []
    scale_records = []

    total_experiment_start = time.perf_counter()

    for scale, filename, expected_rows in EXPERIMENT_SCALES:

        scale_start = time.perf_counter()

        print("\n" + "=" * 60)
        print(f"BAT DAU THUC NGHIEM QUY MO {scale}%")
        print("=" * 60)

        input_path = input_dir / filename

        spark.catalog.clearCache()

        spark.conf.set(
            "spark.sql.shuffle.partitions",
            str(DEFAULT_SHUFFLE_PARTITIONS)
        )

        df_raw, raw_count = read_data(
            spark,
            input_path,
            expected_rows
        )

        df_clean, clean_count, audit_records = clean_data(
            df_raw,
            raw_count
        )

        for audit_record in audit_records:

            audit_records_all.append({
                "scale_pct": scale,
                **audit_record
            })

        df_features, feature_count, feature_summary = (
            build_features(df_clean, clean_count)
        )

        scale_records.append({
            "scale_pct": scale,
            "filename": filename,
            "file_size_bytes": input_path.stat().st_size,
            "raw_count": raw_count,
            "clean_count": clean_count,
            **feature_summary
        })

        # Xuat du lieu mau tai quy mo 100%

        if scale == 100:

            export_sample(df_clean, output_dir)

        # Warm-up khong tinh vao benchmark

        print("\n========== WARM-UP ==========")

        warmup_record, reference_signatures = run_benchmark(
            spark=spark,
            df=df_features,
            feature_count=feature_count,
            config_id="C0",
            shuffle_partitions=DEFAULT_SHUFFLE_PARTITIONS,
            use_cache=False,
            repeat=0,
            scale=scale,
            is_warmup=True
        )

        assert not df_features.is_cached

        scale_benchmark_count = 0

        # Thuc nghiem 6 cau hinh

        for config_id, partitions, use_cache in EXPERIMENT_CONFIGS:

            print("\n" + "-" * 50)

            print(
                f"QUY MO {scale}% - "
                f"CAU HINH {config_id}"
            )

            print("-" * 50)

            for repeat in range(1, N_REPEATS + 1):

                record, signatures = run_benchmark(
                    spark=spark,
                    df=df_features,
                    feature_count=feature_count,
                    config_id=config_id,
                    shuffle_partitions=partitions,
                    use_cache=use_cache,
                    repeat=repeat,
                    scale=scale
                )

                benchmark_records.append(record)

                scale_benchmark_count += 1

                for workload_name in ("W1", "W2", "W3"):

                    reference = reference_signatures[
                        workload_name
                    ]

                    current = signatures[workload_name]

                    same_groups = (
                        current["group_count"]
                        == reference["group_count"]
                    )

                    same_transactions = (
                        current["transaction_count"]
                        == reference["transaction_count"]
                    )

                    same_values = (
                        current["signature"]
                        == reference["signature"]
                    )

                    passed = (
                        same_groups
                        and same_transactions
                        and same_values
                    )

                    validation_records.append({
                        "scale_pct": scale,
                        "config_id": config_id,
                        "repeat": repeat,
                        "workload": workload_name,
                        "same_groups": same_groups,
                        "same_transactions": same_transactions,
                        "same_values": same_values,
                        "passed": passed
                    })

                    assert passed, (
                        f"Ket qua khong nhat quan: "
                        f"{scale}% - {config_id} - "
                        f"Repeat {repeat} - {workload_name}"
                    )

                assert not df_features.is_cached

                assert int(
                    spark.conf.get(
                        "spark.sql.shuffle.partitions"
                    )
                ) == DEFAULT_SHUFFLE_PARTITIONS

                # Luu tien do sau moi luot benchmark

                write_csv(
                    output_dir / "job_benchmark.csv",
                    benchmark_records
                )

                write_csv(
                    output_dir / "job_validation.csv",
                    validation_records
                )

                print(
                    f"TIEN DO: {len(benchmark_records)}/54"
                )

        assert scale_benchmark_count == (
            len(EXPERIMENT_CONFIGS) * N_REPEATS
        )

        scale_elapsed = (
            time.perf_counter() - scale_start
        )

        print("\n========== KET THUC QUY MO ==========")

        print("Quy mo:", scale, "%")

        print(
            "So luot benchmark:",
            scale_benchmark_count
        )

        print(
            f"Tong thoi gian xu ly quy mo: "
            f"{scale_elapsed:.4f} giay"
        )

        print(f"PASS: Hoan thanh quy mo {scale}%.")

        write_csv(
            output_dir / "job_cleaning_audit.csv",
            audit_records_all
        )

        write_csv(
            output_dir / "job_scale_info.csv",
            scale_records
        )

        # Giai phong tai nguyen truoc quy mo tiep theo

        spark.catalog.clearCache()

        del df_raw
        del df_clean
        del df_features
        del reference_signatures

        import gc

        gc.collect()

    total_experiment_time = (
        time.perf_counter() - total_experiment_start
    )

    expected_benchmarks = (
        len(EXPERIMENT_SCALES)
        * len(EXPERIMENT_CONFIGS)
        * N_REPEATS
    )

    expected_checks = expected_benchmarks * 3

    assert len(benchmark_records) == expected_benchmarks

    assert len(validation_records) == expected_checks

    assert all(
        r["passed"] for r in validation_records
    )

    print("\n========== TONG KET THUC NGHIEM ==========")

    print("Tong so quy mo:", len(EXPERIMENT_SCALES))

    print("Tong so cau hinh:", len(EXPERIMENT_CONFIGS))

    print("Tong so benchmark:", len(benchmark_records))

    print("Tong so kiem chung:", len(validation_records))

    print(
        f"Tong thoi gian thuc nghiem: "
        f"{total_experiment_time:.4f} giay"
    )

    print("PASS: Hoan thanh thuc nghiem da quy mo.")

    return (
        benchmark_records,
        validation_records,
        audit_records_all,
        scale_records
    )
def write_csv(file_path, records):

    assert len(records) > 0

    file_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temp_path = file_path.with_suffix(".csv.tmp")

    with open(
        temp_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as f:

        writer = csv.DictWriter(
            f,
            fieldnames=list(records[0].keys())
        )

        writer.writeheader()

        writer.writerows(records)

    os.replace(temp_path, file_path)


def summarize_benchmarks(
    benchmark_records,
    scale_records
):

    print("\n========== TONG HOP KET QUA ==========")

    summary_records = []

    feature_counts = {
        r["scale_pct"]: r["feature_count"]
        for r in scale_records
    }

    for scale, _, _ in EXPERIMENT_SCALES:

        baseline_records = [
            r for r in benchmark_records
            if r["scale_pct"] == scale
            and r["config_id"] == "C0"
        ]

        assert len(baseline_records) == N_REPEATS

        baseline_mean = statistics.mean(
            r["total_time"]
            for r in baseline_records
        )

        for config_id, partitions, use_cache in EXPERIMENT_CONFIGS:

            records = [
                r for r in benchmark_records
                if r["scale_pct"] == scale
                and r["config_id"] == config_id
            ]

            assert len(records) == N_REPEATS

            times = [
                r["total_time"]
                for r in records
            ]

            mean_time = statistics.mean(times)

            std_time = statistics.stdev(times)

            cv_pct = std_time / mean_time * 100

            mean_cache = statistics.mean(
                r["cache_time"]
                for r in records
            )

            mean_w1 = statistics.mean(
                r["w1_time"]
                for r in records
            )

            mean_w2 = statistics.mean(
                r["w2_time"]
                for r in records
            )

            mean_w3 = statistics.mean(
                r["w3_time"]
                for r in records
            )

            speedup = baseline_mean / mean_time

            improvement_pct = (
                1 - mean_time / baseline_mean
            ) * 100

            throughput = (
                feature_counts[scale] / mean_time
            )

            cache_share_pct = (
                mean_cache / mean_time * 100
            )

            summary_records.append({
                "scale_pct": scale,
                "config_id": config_id,
                "shuffle_partitions": partitions,
                "use_cache": use_cache,
                "repeats": len(records),
                "transaction_count": feature_counts[scale],
                "mean_cache_time": mean_cache,
                "mean_w1_time": mean_w1,
                "mean_w2_time": mean_w2,
                "mean_w3_time": mean_w3,
                "min_time": min(times),
                "max_time": max(times),
                "mean_time": mean_time,
                "std_time": std_time,
                "cv_pct": cv_pct,
                "cache_share_pct": cache_share_pct,
                "speedup": speedup,
                "improvement_pct": improvement_pct,
                "throughput": throughput
            })

            print(
                f"Scale={scale}% | "
                f"Config={config_id} | "
                f"Mean={mean_time:.4f}s | "
                f"SD={std_time:.4f}s | "
                f"CV={cv_pct:.2f}% | "
                f"Speedup={speedup:.4f} | "
                f"Improvement={improvement_pct:.2f}% | "
                f"Throughput={throughput:.2f}"
            )

    assert len(summary_records) == 18

    print("\n========== CAU HINH TOT NHAT ==========")

    for scale, _, _ in EXPERIMENT_SCALES:

        scale_summary = [
            r for r in summary_records
            if r["scale_pct"] == scale
        ]

        best = min(
            scale_summary,
            key=lambda r: r["mean_time"]
        )

        print(
            f"Scale={scale}% | "
            f"Best={best['config_id']} | "
            f"Mean={best['mean_time']:.4f}s"
        )

    print("PASS: Hoan thanh tong hop ket qua.")

    return summary_records


def evaluate_scalability(summary_records):

    print("\n========== DANH GIA KHA NANG MO RONG ==========")

    scalability_records = []

    for config_id, partitions, use_cache in EXPERIMENT_CONFIGS:

        records = {
            r["scale_pct"]: r
            for r in summary_records
            if r["config_id"] == config_id
        }

        assert set(records.keys()) == {25, 50, 100}

        t25 = records[25]["mean_time"]
        t50 = records[50]["mean_time"]
        t100 = records[100]["mean_time"]

        n25 = records[25]["transaction_count"]
        n50 = records[50]["transaction_count"]
        n100 = records[100]["transaction_count"]

        growth_50_25 = t50 / t25
        growth_100_50 = t100 / t50
        growth_100_25 = t100 / t25

        data_growth_50_25 = n50 / n25
        data_growth_100_25 = n100 / n25

        efficiency_50_25 = (
            data_growth_50_25 / growth_50_25
        ) * 100

        efficiency_100_25 = (
            data_growth_100_25 / growth_100_25
        ) * 100

        scalability_records.append({
            "config_id": config_id,
            "shuffle_partitions": partitions,
            "use_cache": use_cache,
            "mean_time_25": t25,
            "mean_time_50": t50,
            "mean_time_100": t100,
            "growth_50_25": growth_50_25,
            "growth_100_50": growth_100_50,
            "growth_100_25": growth_100_25,
            "data_growth_50_25": data_growth_50_25,
            "data_growth_100_25": data_growth_100_25,
            "efficiency_50_25_pct": efficiency_50_25,
            "efficiency_100_25_pct": efficiency_100_25,
            "throughput_25": records[25]["throughput"],
            "throughput_50": records[50]["throughput"],
            "throughput_100": records[100]["throughput"],
            "speedup_25": records[25]["speedup"],
            "speedup_50": records[50]["speedup"],
            "speedup_100": records[100]["speedup"]
        })

        print(
            f"{config_id} | "
            f"T25={t25:.4f}s | "
            f"T50={t50:.4f}s | "
            f"T100={t100:.4f}s | "
            f"G50/25={growth_50_25:.4f} | "
            f"G100/25={growth_100_25:.4f} | "
            f"Efficiency={efficiency_100_25:.2f}%"
        )

    assert len(scalability_records) == 6

    print("PASS: Hoan thanh danh gia kha nang mo rong.")

    return scalability_records
def export_sample(df_clean, output_dir):

    print("\n========== XUAT DU LIEU MAU ==========")

    sample_rows = df_clean.limit(1000).collect()

    assert len(sample_rows) == 1000

    sample_path = output_dir / "mau_1000_dong.csv"

    with open(
        sample_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as f:

        writer = csv.writer(f)

        writer.writerow(df_clean.columns)

        for row in sample_rows:

            writer.writerow(list(row))

    with open(
        sample_path,
        "r",
        encoding="utf-8"
    ) as f:

        reader = csv.reader(f)

        header = next(reader)

        sample_count = sum(1 for row in reader)

    assert header == EXPECTED_COLUMNS

    assert sample_count == 1000

    print("File mau:", sample_path)

    print("So dong du lieu:", sample_count)

    print("So cot:", len(header))

    print("PASS: Xuat du lieu mau thanh cong.")


def main():

    job_start = time.perf_counter()

    args = parse_args()

    input_dir = Path(args.input).resolve()

    output_dir = Path(args.output).resolve()

    assert input_dir.is_dir(), (
        f"Thu muc dau vao khong ton tai: {input_dir}"
    )

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    print("=" * 60)

    print("BFF4030 - DO AN CA NHAN")


    print("Chu de: RT02")

    print("Hieu nang xu ly khi quy mo tang")

    print("=" * 60)

    print("Input directory:", input_dir)

    print("Output directory:", output_dir)

    print(
        "Thoi diem bat dau:",
        time.strftime("%Y-%m-%d %H:%M:%S")
    )

    spark = None

    try:

        spark = create_spark()

        print_environment(spark)

        (
            benchmark_records,
            validation_records,
            audit_records,
            scale_records
        ) = run_experiments(
            spark,
            input_dir,
            output_dir
        )

        summary_records = summarize_benchmarks(
            benchmark_records,
            scale_records
        )

        scalability_records = evaluate_scalability(
            summary_records
        )

        output_tables = {
            "job_benchmark.csv": benchmark_records,
            "job_validation.csv": validation_records,
            "job_cleaning_audit.csv": audit_records,
            "job_scale_info.csv": scale_records,
            "job_summary.csv": summary_records,
            "job_scalability.csv": scalability_records
        }

        print("\n========== XUAT KET QUA ==========")

        for filename, records in output_tables.items():

            file_path = output_dir / filename

            write_csv(file_path, records)

            assert file_path.is_file()

            print(
                f"{filename}: "
                f"{len(records)} dong, "
                f"{len(records[0])} cot"
            )

        assert len(benchmark_records) == 54

        assert len(validation_records) == 162

        assert len(audit_records) == 21

        assert len(scale_records) == 3

        assert len(summary_records) == 18

        assert len(scalability_records) == 6

        assert all(
            r["passed"]
            for r in validation_records
        )

        assert (
            output_dir / "mau_1000_dong.csv"
        ).is_file()

        print("\n========== KIEM TRA CUOI CUNG ==========")

        print("So quy mo: 3/3")

        print("So benchmark: 54/54")

        print("So kiem chung dat: 162/162")

        print("So cau hinh tong hop: 18/18")

        print("So bang ket qua: 6/6")

        print("Du lieu mau: 1000 dong")

        print("PASS: Tat ca dieu kien kiem tra deu dat.")

    except Exception as error:

        print(
            "\nERROR: JOB THAT BAI:",
            repr(error),
            file=sys.stderr
        )

        raise

    finally:

        try:

            if spark is not None:

                spark.catalog.clearCache()

                spark.stop()

                print("SparkSession da dung.")

        finally:

            total_job_time = (
                time.perf_counter() - job_start
            )

            print("\n========== THOI GIAN TOAN JOB ==========")

            print(
                f"Tong thoi gian: "
                f"{total_job_time:.4f} giay"
            )

            print(
                f"Tong thoi gian: "
                f"{total_job_time / 60:.4f} phut"
            )

            print(
                "Thoi diem ket thuc:",
                time.strftime("%Y-%m-%d %H:%M:%S")
            )

    print("\nPASS: HOAN THANH TOAN BO CHUONG TRINH.")


if __name__ == "__main__":

    main()









