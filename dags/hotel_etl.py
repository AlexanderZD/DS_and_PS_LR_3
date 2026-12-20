from datetime import datetime, timedelta
from airflow.decorators import dag, task
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

DATA_DIR = "/opt/airflow/data"
STAGE_DIR = f"{DATA_DIR}/stage"
RESULT_DIR = f"{DATA_DIR}/output"
ANALYTICS_DIR = f"{RESULT_DIR}/analytics"

HOTEL_CAPACITY = 300  # общая вместимость отеля для запроса 6

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def get_spark(name: str) -> SparkSession:
    return (
        SparkSession.builder
        .master("local[*]")
        .appName(name)
        .getOrCreate()
    )


def save_csv(df, path: str) -> None:
    """Один CSV-файл с заголовком в указанную папку."""
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)


def check_and_save(df, path: str, label: str) -> dict:
    """Сохраняет результат и проверяет его на непустоту.

    Возвращает словарь с названием пункта и числом строк — он попадёт
    в итоговую проверку через XCom.
    """
    cnt = df.count()
    if cnt == 0:
        print(f"ПРОВЕРКА [{label}]: данные отсутствуют — запрос не вернул ни одной строки")
    else:
        print(f"ПРОВЕРКА [{label}]: строк в результате — {cnt}")
    save_csv(df, path)
    return {"label": label, "rows": cnt}


@dag(
    dag_id="hotel_bookings_etl",
    schedule="0 5 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args=default_args,
    tags=["etl", "pyspark"],
)
def hotel_bookings_etl():

    # ------------------------- Подготовка данных -------------------------

    @task
    def load_data() -> str:
        """Загрузка CSV через PySpark и сборка единой таблицы."""
        spark = get_spark("hotel_load")

        bookings = spark.read.csv(f"{DATA_DIR}/bookings.csv", header=True, inferSchema=True)
        clients = spark.read.csv(f"{DATA_DIR}/clients.csv", header=True, inferSchema=True)
        meal_plans = spark.read.csv(f"{DATA_DIR}/meal_plans.csv", header=True, inferSchema=True)
        room_types = spark.read.csv(f"{DATA_DIR}/room_types.csv", header=True, inferSchema=True)

        df = (
            bookings
            .join(clients, on="client_ID", how="left")
            .join(meal_plans, on="meal_plan_id", how="left")
            .join(room_types, on="room_type_id", how="left")
        )

        df.write.mode("overwrite").parquet(STAGE_DIR)
        spark.stop()
        return STAGE_DIR

    @task
    def enrich_data(stage_path: str) -> str:
        """Обогащение расчётными полями."""
        spark = get_spark("hotel_enrich")
        df = spark.read.parquet(stage_path)

        df = (
            df
            .withColumn("total_nights", F.col("weekend_nights") + F.col("week_nights"))
            .withColumn("booking_date", F.make_date(F.col("year"), F.col("month"), F.col("date")))
            .withColumn("checkin_date", F.expr("date_add(booking_date, lead_time)"))
            .withColumn("checkout_date", F.expr("date_add(checkin_date, total_nights)"))
            .withColumn("total_guests", F.col("n_adults") + F.col("n_children"))
            .withColumn(
                "meal_cost_per_night",
                F.col("n_adults") * F.col("price_per_adult")
                + F.col("n_children") * F.col("price_per_child"),
            )
            .withColumn(
                "total_revenue",
                F.col("avg_room_price") * F.col("total_nights")
                + F.col("meal_cost_per_night") * F.col("total_nights")
                + F.col("car_parking_space") * F.col("total_nights"),
            )
            .withColumn("is_canceled", F.when(F.col("status") == "Canceled", 1).otherwise(0))
            .withColumn("is_not_canceled", F.when(F.col("status") == "Not_Canceled", 1).otherwise(0))
            .withColumn("year_month", F.date_format("booking_date", "yyyy-MM"))
        )

        out_path = f"{RESULT_DIR}/bookings_enriched"
        df.write.mode("overwrite").parquet(out_path)
        spark.stop()
        return out_path

    # ------------------------- Запрос 1 -------------------------

    @task
    def analyze_stay_duration(enriched_path: str):
        """Средняя продолжительность пребывания, подтверждённые брони."""
        spark = get_spark("q1_stay_duration")
        df = spark.read.parquet(enriched_path).filter(F.col("is_not_canceled") == 1)
        results = []

        # 1.1 среднее количество ночей по месяцам и годам
        by_month = (
            df.groupBy("year", "month")
            .agg(F.round(F.avg("total_nights"), 2).alias("avg_nights"))
            .orderBy("year", "month")
        )
        results.append(check_and_save(
            by_month, f"{ANALYTICS_DIR}/q1_1_avg_nights_by_month",
            "Запрос 1.1 — среднее количество ночей по месяцам и годам",
        ))

        # 1.2 скользящее среднее за последние 3 месяца внутри каждого года
        w = Window.partitionBy("year").orderBy("month").rowsBetween(-2, 0)
        rolling = by_month.withColumn(
            "rolling_avg_3m", F.round(F.avg("avg_nights").over(w), 2)
        )
        results.append(check_and_save(
            rolling, f"{ANALYTICS_DIR}/q1_2_rolling_3m",
            "Запрос 1.2 — скользящее среднее за 3 месяца",
        ))

        # 1.3 месяцы с максимальной и минимальной продолжительностью за всё время
        max_month = by_month.orderBy(F.desc("avg_nights")).limit(1)
        min_month = by_month.orderBy(F.asc("avg_nights")).limit(1)
        results.append(check_and_save(
            max_month.unionByName(min_month), f"{ANALYTICS_DIR}/q1_3_max_min",
            "Запрос 1.3 — месяцы с максимальной и минимальной продолжительностью",
        ))

        # 1.4 средняя продолжительность по типам номеров
        by_room = (
            df.groupBy("room_type")
            .agg(F.round(F.avg("total_nights"), 2).alias("avg_nights"))
            .orderBy(F.desc("avg_nights"))
        )
        results.append(check_and_save(
            by_room, f"{ANALYTICS_DIR}/q1_4_by_room_type",
            "Запрос 1.4 — средняя продолжительность по типам номеров",
        ))
        spark.stop()
        return results

    # ------------------------- Запрос 2 -------------------------

    @task
    def analyze_cancellations(enriched_path: str):
        """ТОП-3 месяца по проценту отмен в 2025 году."""
        spark = get_spark("q2_cancellations")
        df = spark.read.parquet(enriched_path).filter(F.col("year") == 2025)

        top3 = (
            df.groupBy("month")
            .agg(
                F.count("*").alias("total_bookings"),
                F.sum("is_canceled").alias("canceled_bookings"),
            )
            .withColumn(
                "cancel_pct",
                F.round(F.col("canceled_bookings") / F.col("total_bookings") * 100, 2),
            )
            .orderBy(F.desc("cancel_pct"))
            .limit(3)
        )
        result = check_and_save(
            top3, f"{ANALYTICS_DIR}/q2_top3_cancellations_2025",
            "Запрос 2 — ТОП-3 месяца по проценту отмен в 2025 году",
        )
        spark.stop()
        return [result]

    # ------------------------- Запрос 3 -------------------------

    @task
    def analyze_lead_time(enriched_path: str):
        """Динамика Lead Time, подтверждённые брони."""
        spark = get_spark("q3_lead_time")
        df = spark.read.parquet(enriched_path).filter(F.col("is_not_canceled") == 1)
        results = []

        # 3.1 средний Lead Time по месяцам и годам
        by_month = (
            df.groupBy("year", "month")
            .agg(F.round(F.avg("lead_time"), 2).alias("avg_lead_time"))
            .orderBy("year", "month")
        )
        results.append(check_and_save(
            by_month, f"{ANALYTICS_DIR}/q3_1_avg_lead_time_by_month",
            "Запрос 3.1 — средний Lead Time по месяцам и годам",
        ))

        # 3.2 статистика Lead Time по рыночным сегментам
        by_segment = (
            df.groupBy("market_segment")
            .agg(
                F.round(F.avg("lead_time"), 2).alias("avg_lead_time"),
                F.min("lead_time").alias("min_lead_time"),
                F.max("lead_time").alias("max_lead_time"),
                F.round(F.percentile_approx("lead_time", 0.5), 2).alias("median_lead_time"),
            )
            .orderBy(F.desc("avg_lead_time"))
        )
        results.append(check_and_save(
            by_segment, f"{ANALYTICS_DIR}/q3_2_lead_time_by_segment",
            "Запрос 3.2 — статистика Lead Time по рыночным сегментам",
        ))
        spark.stop()
        return results

    # ------------------------- Запрос 4 -------------------------

    @task
    def analyze_revenue_pivot(enriched_path: str):
        """Средняя выручка подтверждённых броней + PIVOT-таблица."""
        spark = get_spark("q4_revenue")
        df = spark.read.parquet(enriched_path).filter(F.col("is_not_canceled") == 1)
        results = []

        # 4.1 средняя выручка по месяцам и годам
        by_month = (
            df.groupBy("year", "month")
            .agg(F.round(F.avg("total_revenue"), 2).alias("avg_revenue"))
            .orderBy("year", "month")
        )
        results.append(check_and_save(
            by_month, f"{ANALYTICS_DIR}/q4_1_avg_revenue_by_month",
            "Запрос 4.1 — средняя выручка по месяцам и годам",
        ))

        # 4.2 PIVOT: строки — годы, столбцы — месяцы 1..12
        pivot = (
            df.groupBy("year")
            .pivot("month", list(range(1, 13)))
            .agg(F.round(F.avg("total_revenue"), 2))
        )
        for m in range(1, 13):
            pivot = pivot.withColumnRenamed(str(m), f"m{m}")
        results.append(check_and_save(
            pivot.orderBy("year"), f"{ANALYTICS_DIR}/q4_2_pivot_revenue",
            "Запрос 4.2 — PIVOT-таблица средней выручки",
        ))
        spark.stop()
        return results

    # ------------------------- Запрос 5 -------------------------

    @task
    def analyze_valuable_guests(enriched_path: str):
        """Ценность постоянных гостей."""
        spark = get_spark("q5_valuable_guests")
        df = spark.read.parquet(enriched_path)
        results = []

        total = df.agg(
            F.count("*").alias("all_bookings"),
            F.round(F.sum("total_revenue"), 2).alias("all_revenue"),
        ).collect()[0]
        all_revenue = total["all_revenue"]

        # 5.1 брони и выручка постоянных гостей + доля в общем доходе
        # агрегат всегда возвращает одну строку, поэтому пустоту проверяем по значению
        repeated_row = (
            df.filter(F.col("repeated_guest") == 1)
            .agg(
                F.count("*").alias("repeated_bookings"),
                F.round(F.sum("total_revenue"), 2).alias("repeated_revenue"),
            )
            .collect()[0]
        )
        if repeated_row["repeated_bookings"] == 0:
            print("ПРОВЕРКА [Запрос 5.1 — итоги по постоянным гостям]: данные отсутствуют — нет броней постоянных гостей")
            q5_1 = {"label": "Запрос 5.1 — итоги по постоянным гостям", "rows": 0}
            df.filter(F.col("repeated_guest") == 1).limit(0).write.mode("overwrite").option("header", True).csv(
                f"{ANALYTICS_DIR}/q5_1_repeated_guests_totals")
        else:
            repeated = spark.createDataFrame(
                [repeated_row]
            ).withColumn(
                "revenue_share_pct",
                F.round(F.col("repeated_revenue") / all_revenue * 100, 2),
            )
            q5_1 = check_and_save(
                repeated, f"{ANALYTICS_DIR}/q5_1_repeated_guests_totals",
                "Запрос 5.1 — итоги по постоянным гостям",
            )
        results.append(q5_1)

        # 5.2 топ-5 броней по выручке и доля каждой
        top5 = (
            df.orderBy(F.desc("total_revenue"))
            .select("ID", "client_ID", "client_name", "repeated_guest", "total_revenue")
            .limit(5)
            .withColumn("revenue_share_pct", F.round(F.col("total_revenue") / all_revenue * 100, 2))
        )
        results.append(check_and_save(
            top5, f"{ANALYTICS_DIR}/q5_2_top5_bookings",
            "Запрос 5.2 — топ-5 броней по выручке",
        ))

        # 5.3 сравнение топ-5 со средним и медианным значениями
        stats = df.agg(
            F.round(F.avg("total_revenue"), 2).alias("avg_revenue"),
            F.round(F.percentile_approx("total_revenue", 0.5), 2).alias("median_revenue"),
        ).withColumn("placeholder", F.lit(1))
        top5_stats = top5.withColumn("placeholder", F.lit(1))
        comparison = top5_stats.join(stats, on="placeholder", how="left").drop("placeholder")
        comparison = comparison.withColumn(
            "vs_avg_pct",
            F.round((F.col("total_revenue") / F.col("avg_revenue") - 1) * 100, 1),
        )
        results.append(check_and_save(
            comparison, f"{ANALYTICS_DIR}/q5_3_top5_vs_stats",
            "Запрос 5.3 — сравнение топ-5 со средним и медианным значениями",
        ))
        spark.stop()
        return results

    # ------------------------- Запрос 6 -------------------------

    @task
    def analyze_occupancy(enriched_path: str):
        """Ежедневная занятость отеля с полным календарём дат."""
        spark = get_spark("q6_occupancy")
        df = spark.read.parquet(enriched_path).filter(F.col("total_nights") > 0)
        results = []

        # если данных о бронях нет — все пункты запроса пустые
        if df.count() == 0:
            print("ПРОВЕРКА [Запрос 6]: данные отсутствуют — нет броней для расчёта занятости")
            spark.stop()
            return [
                {"label": f"Запрос 6.{p} — отчёт о занятости отеля", "rows": 0}
                for p in range(1, 7)
            ]

        # 6.1 минимальная и максимальная даты заезда
        bounds = df.agg(
            F.min("checkin_date").alias("min_checkin"),
            F.max("checkout_date").alias("max_checkout"),
        )
        results.append(check_and_save(
            bounds, f"{ANALYTICS_DIR}/q6_1_date_bounds",
            "Запрос 6.1 — минимальная и максимальная даты",
        ))

        # 6.2 полный календарь с 2022-01-01 по 2026-12-12
        calendar = spark.range(1).select(
            F.explode(
                F.expr("sequence(to_date('2022-01-01'), to_date('2026-12-12'), interval 1 day)")
            ).alias("stay_date")
        )
        results.append({"label": "Запрос 6.2 — календарь дат", "rows": calendar.count()})

        # 6.3 гости на каждый день + 6.4 процент загрузки
        daily_guests = (
            df.select("total_guests", F.explode(
                F.expr("sequence(checkin_date, date_sub(checkout_date, 1), interval 1 day)")
            ).alias("stay_date"))
            .groupBy("stay_date")
            .agg(F.sum("total_guests").alias("guests"))
        )

        daily = (
            calendar.join(daily_guests, on="stay_date", how="left")
            .fillna(0, subset=["guests"])
        ).withColumn(
            "occupancy_pct", F.round(F.col("guests") / F.lit(HOTEL_CAPACITY) * 100, 2)
        )
        results.append(check_and_save(
            daily.orderBy("stay_date"), f"{ANALYTICS_DIR}/q6_3_4_daily_occupancy",
            "Запросы 6.3–6.4 — ежедневная занятость и процент загрузки",
        ))

        # 6.5 агрегаты за весь период
        aggregates = daily.agg(
            F.round(F.avg("guests"), 2).alias("avg_guests_per_day"),
            F.round(F.avg("occupancy_pct"), 2).alias("avg_occupancy_pct"),
            F.max("guests").alias("max_guests"),
            F.min("guests").alias("min_guests"),
            F.sum(F.when(F.col("guests") == 0, 1).otherwise(0)).alias("empty_days"),
        )
        results.append(check_and_save(
            aggregates, f"{ANALYTICS_DIR}/q6_5_aggregates",
            "Запрос 6.5 — агрегированные показатели за период",
        ))

        # 6.6 топ-5 самых загруженных и топ-5 наименее загруженных (не пустых) дней
        top5 = daily.orderBy(F.desc("guests"), "stay_date").limit(5)
        bottom5 = daily.filter(F.col("guests") > 0).orderBy("guests", "stay_date").limit(5)
        results.append(check_and_save(
            top5, f"{ANALYTICS_DIR}/q6_6_top5_busiest",
            "Запрос 6.6 — топ-5 дней с наибольшей загрузкой",
        ))
        results.append(check_and_save(
            bottom5, f"{ANALYTICS_DIR}/q6_6_bottom5_least_busy",
            "Запрос 6.6 — топ-5 дней с наименьшей загрузкой (не пустых)",
        ))
        spark.stop()
        return results

    # ------------------------- Проверка результатов -------------------------

    @task
    def validate_results(all_results) -> dict:
        """Сводная проверка: ни один аналитический запрос не должен быть пустым."""
        items = [item for task_results in all_results for item in task_results]
        empty = [item["label"] for item in items if item["rows"] == 0]

        print("=" * 60)
        if empty:
            print("ПРОВЕРКА РЕЗУЛЬТАТОВ: обнаружены пустые результаты!")
            for label in empty:
                print(f"Сообщение об отсутствии данных: {label}")
            print("=" * 60)
            return {"ok": False, "empty": empty}

        print(f"ПРОВЕРКА РЕЗУЛЬТАТОВ ПРОЙДЕНА: все {len(items)} результатов непустые")
        for item in items:
            print(f"  [{item['label']}] — {item['rows']} строк")
        print("=" * 60)
        return {"ok": True, "empty": []}

    # ------------------------- Контроль статуса DAG -------------------------

    @task(trigger_rule="all_done")
    def report_status(validation: dict | None = None):
        """Формирует итоговое сообщение о статусе выполнения DAG."""
        if validation is None:
            # validate_results не выполнилась — значит, до неё что-то упало:
            # подготовка данных или один из аналитических запросов
            print("=" * 60)
            print("ИТОГ: DAG ЗАВЕРШИЛСЯ НЕУСПЕШНО")
            print("Одна или несколько задач завершились с ошибкой,")
            print("поэтому сводная проверка результатов не выполнялась.")
            print("Смотрите логи упавших задач в UI Airflow.")
            print("=" * 60)
            raise RuntimeError("DAG неуспешен: есть задачи, завершившиеся с ошибкой")

        if not validation["ok"]:
            print("=" * 60)
            print("ИТОГ: DAG ЗАВЕРШИЛСЯ НЕУСПЕШНО")
            print("Проверка результатов выявила проблему — пустые результаты:")
            for label in validation["empty"]:
                print(f"  {label}")
            print("=" * 60)
            raise RuntimeError(
                "DAG неуспешен: проверка результатов не пройдена ("
                + ", ".join(validation["empty"]) + ")"
            )

        print("=" * 60)
        print("ИТОГ: DAG ВЫПОЛНЕН УСПЕШНО")
        print("Все задачи подготовки, аналитические запросы и проверки завершились успешно")
        print("=" * 60)

    # ------------------------- Оркестрация -------------------------

    enriched = enrich_data(load_data())

    # шесть аналитических задач расходятся параллельно после подготовки
    q1 = analyze_stay_duration(enriched)
    q2 = analyze_cancellations(enriched)
    q3 = analyze_lead_time(enriched)
    q4 = analyze_revenue_pivot(enriched)
    q5 = analyze_valuable_guests(enriched)
    q6 = analyze_occupancy(enriched)

    # сводная проверка всех результатов
    validation = validate_results([q1, q2, q3, q4, q5, q6])

    # итоговое сообщение о статусе DAG
    report_status(validation)


hotel_bookings_etl()
