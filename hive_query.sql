-- 使用数据库
CREATE DATABASE IF NOT EXISTS dividend_db;
USE dividend_db;

-- ==================== 创建外部表读取Spark清洗后的Parquet数据 ====================
-- 外部表：数据存储在HDFS上，删除表不会删除数据

-- 1. 读取清洗后的股票数据
DROP TABLE IF EXISTS stocks_clean_ext;
CREATE EXTERNAL TABLE stocks_clean_ext (
    `exchange` STRING,      -- 交易所（反引号包裹，避免与关键字冲突）
    symbol STRING,          -- 股票代码
    trade_date STRING,      -- 交易日期
    open DOUBLE,            -- 开盘价
    high DOUBLE,            -- 最高价
    low DOUBLE,             -- 最低价
    close DOUBLE,           -- 收盘价
    volume INT,             -- 成交量
    adj_close DOUBLE        -- 复权收盘价
)
STORED AS PARQUET          -- 指定Parquet格式，与Spark输出格式一致
LOCATION '/user/hadoop/dividend/clean_data/stocks_clean';
-- 2. 读取清洗后的股息数据
DROP TABLE IF EXISTS dividends_clean_ext;
CREATE EXTERNAL TABLE dividends_clean_ext (
    `exchange` STRING,
    symbol STRING,
    ex_date STRING,
    dividends DOUBLE
)
STORED AS PARQUET
LOCATION '/user/hadoop/dividend/clean_data/dividends_clean';
-- 3. 读取关联宽表（核心分析表）
DROP TABLE IF EXISTS dws_dividend_ext;
CREATE EXTERNAL TABLE dws_dividend_ext (
    symbol STRING,
    `exchange` STRING,
    ex_date STRING,
    dividends DOUBLE,
    close_price DOUBLE,
    dividend_yield DOUBLE   -- 股息率
)
STORED AS PARQUET
LOCATION '/user/hadoop/dividend/clean_data/dws_dividend';

-- ==================== 验证数据加载 ====================
-- 查看各表记录数
SELECT 'stocks_clean' as table_name, COUNT(*) as record_count FROM stocks_clean_ext
UNION ALL
SELECT 'dividends_clean', COUNT(*) FROM dividends_clean_ext
UNION ALL
SELECT 'dws_dividend', COUNT(*) FROM dws_dividend_ext;

-- 查看样例数据
SELECT * FROM dws_dividend_ext LIMIT 10;

-- ==================== 查询分析 ====================

-- 查询1: TOP20高股息股票（与Spark结果对比验证）
SELECT
    ROW_NUMBER() OVER (ORDER BY avg_yield DESC) as rank,
    symbol,
    `exchange`,
    ROUND(avg_yield, 4) as avg_dividend_yield,
    ROUND(max_yield, 4) as max_dividend_yield,
    dividend_count
FROM (
    SELECT
        symbol,
        `exchange`,
        AVG(dividend_yield) as avg_yield,
        MAX(dividend_yield) as max_yield,
        COUNT(*) as dividend_count
    FROM dws_dividend_ext
    GROUP BY symbol, `exchange`
    HAVING COUNT(*) >= 3
) t
ORDER BY avg_yield DESC
LIMIT 20;

-- 查询2: 各交易所平均股息率对比
SELECT
    `exchange`,
    COUNT(DISTINCT symbol) as stock_count,
    ROUND(AVG(dividend_yield), 4) as avg_yield,
    ROUND(MAX(dividend_yield), 4) as max_yield
FROM dws_dividend_ext
GROUP BY `exchange`
ORDER BY avg_yield DESC;

-- 查询3: 股息率分布统计（分组统计）
SELECT
    CASE
        WHEN dividend_yield < 0.01 THEN '0-1%'
        WHEN dividend_yield < 0.02 THEN '1-2%'
        WHEN dividend_yield < 0.03 THEN '2-3%'
        WHEN dividend_yield < 0.04 THEN '3-4%'
        WHEN dividend_yield < 0.05 THEN '4-5%'
        ELSE '5%以上'
    END as yield_range,
    COUNT(*) as record_count,
    COUNT(DISTINCT symbol) as stock_count
FROM dws_dividend_ext
GROUP BY
    CASE
        WHEN dividend_yield < 0.01 THEN '0-1%'
        WHEN dividend_yield < 0.02 THEN '1-2%'
        WHEN dividend_yield < 0.03 THEN '2-3%'
        WHEN dividend_yield < 0.04 THEN '3-4%'
        WHEN dividend_yield < 0.05 THEN '4-5%'
        ELSE '5%以上'
    END
ORDER BY yield_range;

-- 查询4: 股息支付次数最多的股票
SELECT
    symbol,
    `exchange`,
    COUNT(*) as dividend_count,
    ROUND(AVG(dividends), 4) as avg_dividend,
    ROUND(MIN(dividends), 4) as min_dividend,
    ROUND(MAX(dividends), 4) as max_dividend
FROM dws_dividend_ext
GROUP BY symbol, `exchange`
ORDER BY dividend_count DESC
LIMIT 20;

-- 查询5: 特定股票股息历史（以ABXA为例）
SELECT
    ex_date,
    dividends,
    close_price,
    ROUND(dividend_yield * 100, 2) as yield_pct
FROM dws_dividend_ext
WHERE symbol = 'ABXA'
ORDER BY ex_date DESC
LIMIT 20;

-- 查询6: 股息增长趋势（计算环比增长率）
SELECT
    symbol,
    ex_date,
    dividends,
    LAG(dividends) OVER (PARTITION BY symbol ORDER BY ex_date) as prev_dividend,
    ROUND((dividends - LAG(dividends) OVER (PARTITION BY symbol ORDER BY ex_date)) /
          LAG(dividends) OVER (PARTITION BY symbol ORDER BY ex_date) * 100, 2) as growth_rate_pct
FROM dws_dividend_ext
WHERE symbol IN ('ABXA', 'AHGP')
ORDER BY symbol, ex_date;

-- 查询7: 单次高分红股票分析
SELECT
    symbol,
    `exchange`,
    ROUND(AVG(dividend_yield), 4) as avg_yield,
    ROUND(STDDEV(dividend_yield), 4) as yield_volatility,
    COUNT(*) as record_count
FROM dws_dividend_ext
GROUP BY symbol, `exchange`
HAVING AVG(dividend_yield) > 0.02 AND STDDEV(dividend_yield) < 0.01
ORDER BY avg_yield DESC
LIMIT 20;

