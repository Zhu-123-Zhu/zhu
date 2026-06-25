#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
高股息股票分析系统 - Spark数据清洗与分析模块
技术栈：Hadoop(HDFS存储) + Spark(计算引擎)
功能：读取原始CSV -> 数据清洗 -> 计算股息率 -> 保存到HDFS
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, count, max, round, lag, when,
    sum as spark_sum, row_number, desc
)
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# ==================== 1. 创建SparkSession ====================
# master("local[*]") 使用本地模式，[*]表示使用所有CPU核心
spark = SparkSession.builder \
    .appName("DividendAnalysis") \
    .master("local[*]") \
    .getOrCreate()

print("Spark版本: {}".format(spark.version))

# ==================== 2. 定义数据Schema ====================
# 由于CSV文件没有header行，需要手动定义每列的名称和类型
stocks_schema = StructType([
    StructField("exchange", StringType(), True),   # 交易所
    StructField("symbol", StringType(), True),       # 股票代码
    StructField("trade_date", StringType(), True),   # 交易日期
    StructField("open", DoubleType(), True),         # 开盘价
    StructField("high", DoubleType(), True),         # 最高价
    StructField("low", DoubleType(), True),          # 最低价
    StructField("close", DoubleType(), True),        # 收盘价
    StructField("volume", IntegerType(), True),      # 成交量
    StructField("adj_close", DoubleType(), True)     # 复权收盘价
])

dividends_schema = StructType([
    StructField("exchange", StringType(), True),     # 交易所
    StructField("symbol", StringType(), True),       # 股票代码
    StructField("ex_date", StringType(), True),      # 除息日
    StructField("dividends", DoubleType(), True)     # 股息金额
])

# ==================== 3. 从HDFS读取CSV数据 ====================
# option("header", "false") 表示CSV第一行是数据，不是列名
# option("delimiter", ",") 指定逗号分隔
print("开始读取股票数据...")
stocks = spark.read \
    .schema(stocks_schema) \
    .option("header", "false") \
    .option("delimiter", ",") \
    .csv("hdfs:///user/hadoop/dividend/data/stocks/stocks.csv")

print("开始读取股息数据...")
dividends = spark.read \
    .schema(dividends_schema) \
    .option("header", "false") \
    .option("delimiter", ",") \
    .csv("hdfs:///user/hadoop/dividend/data/dividends/dividends.csv")

print("股票数据总记录数: {}".format(stocks.count()))
print("股息数据总记录数: {}".format(dividends.count()))

# 显示样例数据
print("\n股票数据样例:")
stocks.show(5)
print("\n股息数据样例:")
dividends.show(5)

# ==================== 4. 数据清洗 ====================
# 过滤条件：去除空值和异常值（收盘价必须大于0）
print("\n开始数据清洗...")
stocks_clean = stocks.filter(
    (col("trade_date").isNotNull()) &
    (col("close").isNotNull()) &
    (col("close") > 0)
)

# 过滤条件：股息金额必须大于0
dividends_clean = dividends.filter(
    (col("dividends").isNotNull()) &
    (col("dividends") > 0)
)

print("清洗后股票数据: {} 条".format(stocks_clean.count()))
print("清洗后股息数据: {} 条".format(dividends_clean.count()))

# ==================== 5. 股息数据去重 ====================
# 使用ROW_NUMBER窗口函数：按(exchange, symbol, ex_date)分区
# 同一股票同一天多次分红，保留股息金额最大的一条
print("\n开始去重...")
w = Window.partitionBy("exchange", "symbol", "ex_date").orderBy(desc("dividends"))
dividends_dedup = dividends_clean \
    .withColumn("rn", row_number().over(w)) \
    .filter(col("rn") == 1) \
    .drop("rn")

print("去重后股息数据: {} 条".format(dividends_dedup.count()))

# ==================== 6. 关联计算股息率 ====================
# JOIN条件：股票代码、交易所、日期都匹配
# 股息率 = 股息金额 / 收盘价
print("\n开始关联计算股息率...")
dws = dividends_dedup.join(
    stocks_clean,
    (dividends_dedup["symbol"] == stocks_clean["symbol"]) &
    (dividends_dedup["exchange"] == stocks_clean["exchange"]) &
    (dividends_dedup["ex_date"] == stocks_clean["trade_date"]),
    "inner"
).select(
    dividends_dedup["symbol"],
    dividends_dedup["exchange"],
    dividends_dedup["ex_date"],
    dividends_dedup["dividends"],
    stocks_clean["close"].alias("close_price"),
    round(dividends_dedup["dividends"] / stocks_clean["close"], 4).alias("dividend_yield")
)

print("关联成功记录数: {} 条".format(dws.count()))
print("\n关联结果样例:")
dws.show(10)

# ==================== 7. 保存清洗结果到HDFS ====================
# 使用Parquet格式：列式存储，压缩率高，查询性能好
# Hive可以直接读取Parquet格式的文件
print("\n开始保存结果到HDFS...")

stocks_clean.write \
    .mode("overwrite") \
    .parquet("/user/hadoop/dividend/clean_data/stocks_clean")

dividends_dedup.write \
    .mode("overwrite") \
    .parquet("/user/hadoop/dividend/clean_data/dividends_clean")

dws.write \
    .mode("overwrite") \
    .parquet("/user/hadoop/dividend/clean_data/dws_dividend")

print("数据已保存到HDFS:")
print("  - /user/hadoop/dividend/clean_data/stocks_clean")
print("  - /user/hadoop/dividend/clean_data/dividends_clean")
print("  - /user/hadoop/dividend/clean_data/dws_dividend")

# ==================== 8. TOP20高股息股票分析 ====================
print("\n" + "="*50)
print("TOP 20 高股息股票分析")
print("="*50)

# 统计每只股票：平均股息率、最高股息率、分红次数
# 筛选分红次数>=3的股票（确保数据稳定性）
stock_stats = dws.groupBy("symbol", "exchange").agg(
    avg("dividend_yield").alias("avg_yield"),
    max("dividend_yield").alias("max_yield"),
    count("ex_date").alias("dividend_count")
).filter(col("dividend_count") >= 3)

# 使用ROW_NUMBER窗口函数排名
window_rank = Window.orderBy(desc("avg_yield"))
top20 = stock_stats \
    .withColumn("rank", row_number().over(window_rank)) \
    .filter(col("rank") <= 20)

# 显示结果
top20.select("rank", "symbol", "exchange", "avg_yield", "max_yield", "dividend_count").show(20)

# 保存TOP20结果到HDFS（CSV格式，方便查看）
top20.coalesce(1) \
    .write.mode("overwrite") \
    .option("header", "true") \
    .csv("/user/hadoop/dividend/result/top20")

print("TOP20结果已保存: /user/hadoop/dividend/result/top20")

# ==================== 9. 股息连续增长股票分析 ====================
print("\n" + "="*50)
print("股息连续增长股票分析")
print("="*50)

# 使用LAG窗口函数：计算相邻两次分红的差值
w2 = Window.partitionBy("symbol", "exchange").orderBy("ex_date")
growth = dws \
    .withColumn("prev_dividend", lag("dividends").over(w2)) \
    .withColumn("is_increasing",
                when(col("dividends") > col("prev_dividend"), 1).otherwise(0))

# 统计每只股票：总分红次数、增长次数
# 筛选条件：分红>=4次，且增长次数>=总次数-1（即几乎每次都在增长）
growing = growth.groupBy("symbol", "exchange").agg(
    count("*").alias("total_dividends"),
    spark_sum("is_increasing").alias("increasing_count")
).filter(
    (col("total_dividends") >= 4) &
    (col("increasing_count") >= col("total_dividends") - 1)
)

growing.show(20)

# 保存结果
growing.coalesce(1) \
    .write.mode("overwrite") \
    .option("header", "true") \
    .csv("/user/hadoop/dividend/result/growing")

print("连续增长股票结果已保存: /user/hadoop/dividend/result/growing")

print("\n" + "="*50)
print("Spark清洗分析完成！")
print("="*50)

spark.stop()

