#!/bin/bash
# 高股息股票分析与挖掘系统 - 一键执行脚本

echo "=========================================="
echo "高股息股票分析与挖掘系统"
echo "执行时间: $(date)"
echo "=========================================="

PROJECT_DIR=/home/hadoop/dividend_project
SPARK_HOME=/usr/local/spark

# 创建结果目录
mkdir -p $PROJECT_DIR/output
hdfs dfs -mkdir -p /user/hadoop/dividend/result
hdfs dfs -mkdir -p /user/hadoop/dividend/clean_data

echo "[1/3] Spark数据清洗与分析..."
cd $SPARK_HOME
PYSPARK_PYTHON=python3 ./bin/spark-submit --master local[*] $PROJECT_DIR/analysis.py

echo "[2/3] Hive数据查询..."
hive -f $PROJECT_DIR/hive_query.sql > $PROJECT_DIR/output/hive_query_result.txt

echo "[3/3] 数据可视化..."
python3 $PROJECT_DIR/visualization.py

echo "=========================================="
echo "项目执行完成！"
echo "结果文件:"
echo "  - Spark结果: HDFS /user/hadoop/dividend/result/"
echo "  - Hive查询结果: $PROJECT_DIR/output/hive_query_result.txt"
echo "  - 可视化图表: $PROJECT_DIR/output/"
echo "=========================================="

