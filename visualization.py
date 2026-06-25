#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
高股息股票分析系统 - 数据可视化模块（纯Python，无外部依赖）
"""

import csv
import os

output_dir = "/home/hadoop/dividend_project/output"
os.makedirs(output_dir, exist_ok=True)

# ==================== 1. 从HDFS下载结果 ====================
print("从HDFS下载分析结果...")
os.system("hdfs dfs -get /user/hadoop/dividend/result/top20/part-* /tmp/top20.csv 2>/dev/null")

# ==================== 2. 读取CSV ====================
def read_csv(filename):
    """读取CSV文件，处理空文件情况"""
    if not os.path.exists(filename) or os.path.getsize(filename) == 0:
        return [], []
    with open(filename, 'r') as f:
        reader = csv.reader(f)
        try:
            header = next(reader)
        except StopIteration:
            return [], []
        data = list(reader)
    return header, data

header, top20_data = read_csv("/tmp/top20.csv")
print("TOP20列名:", header)
print("TOP20数据条数:", len(top20_data))

# ==================== 3. 生成HTML报告 ====================
html = """<html>
<head>
    <meta charset="utf-8">
    <title>高股息股票分析报告</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 40px; background: #f5f5f5; }
        .container { background: white; padding: 30px; border-radius: 8px; box-shadow: 0 2px 10px rgba(0,0,0,0.1); }
        h1 { color: #2c3e50; border-bottom: 3px solid #3498db; padding-bottom: 15px; }
        h2 { color: #34495e; margin-top: 30px; }
        table { border-collapse: collapse; width: 100%; margin: 20px 0; font-size: 14px; }
        th { background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; padding: 12px; text-align: left; }
        td { border: 1px solid #ddd; padding: 10px; }
        tr:nth-child(even) { background-color: #f8f9fa; }
        tr:hover { background-color: #e3f2fd; }
        .rank-1 { background: #ffd700 !important; font-weight: bold; }
        .rank-2 { background: #c0c0c0 !important; }
        .rank-3 { background: #cd7f32 !important; }
        .chart { margin: 20px 0; }
        .bar { height: 30px; background: linear-gradient(90deg, #667eea 0%, #764ba2 100%); border-radius: 4px; margin: 5px 0; display: flex; align-items: center; padding-left: 10px; color: white; font-weight: bold; }
        .summary { background: #e8f5e9; padding: 15px; border-radius: 6px; margin: 20px 0; }
    </style>
</head>
<body>
    <div class="container">
    <h1>高股息股票分析与挖掘系统 - 分析报告</h1>
"""

# TOP20表格
html += "<h2>TOP 20 高股息股票排名</h2>"
html += "<table><tr>"
for h in header:
    html += "<th>{}</th>".format(h)
html += "</tr>"

for i, row in enumerate(top20_data[:20]):
    css_class = ""
    if i == 0:
        css_class = "rank-1"
    elif i == 1:
        css_class = "rank-2"
    elif i == 2:
        css_class = "rank-3"
    
    html += "<tr class='{}'>".format(css_class)
    for cell in row:
        html += "<td>{}</td>".format(cell)
    html += "</tr>"
html += "</table>"

# 简单柱状图（HTML + CSS）
html += "<h2>TOP 10 股息率可视化</h2>"
html += "<div class='chart'>"

# 解析数据生成CSS柱状图
max_yield = 0
chart_data = []
for row in top20_data[:10]:
    if len(row) > 3:
        symbol = row[1]
        try:
            yield_val = float(row[3])
            chart_data.append((symbol, yield_val))
            if yield_val > max_yield:
                max_yield = yield_val
        except:
            pass

for symbol, yield_val in chart_data:
    width_pct = (yield_val / max_yield) * 100 if max_yield > 0 else 0
    html += "<div style='margin: 8px 0;'>"
    html += "<div style='display: inline-block; width: 80px; font-weight: bold;'>{}</div>".format(symbol)
    html += "<div style='display: inline-block; width: 400px; background: #eee; border-radius: 4px;'>"
    html += "<div style='width: {:.1f}%; height: 25px; background: linear-gradient(90deg, #667eea 0%, #764ba2 100%); border-radius: 4px; text-align: right; padding-right: 8px; color: white; line-height: 25px; font-size: 12px;'>".format(width_pct)
    html += "{:.4f}".format(yield_val)
    html += "</div></div></div>"

html += "</div>"

# 统计摘要
html += "<div class='summary'>"
html += "<h3>数据摘要</h3>"
html += "<p><strong>总分析股票数:</strong> {}</p>".format(len(top20_data))
html += "<p><strong>数据来源:</strong> NASDAQ / NYSE 交易所历史数据</p>"
html += "<p><strong>分析时间:</strong> 2026年</p>"
html += "</div>"

html += "</div></body></html>"

# 保存
with open("{}/analysis_report.html".format(output_dir), "w", encoding="utf-8") as f:
    f.write(html)

print("已保存: {}/analysis_report.html".format(output_dir))

# ==================== 4. 生成ASCII文本图表 ====================
def ascii_bar_chart(data, labels, title, width=50):
    """生成ASCII柱状图"""
    if not data:
        return title + "\n" + "=" * 60 + "\n暂无数据\n" + "=" * 60
    
    max_val = max(data)
    result = [title]
    result.append("=" * 60)
    
    for label, value in zip(labels, data):
        bar_len = int((value / max_val) * width) if max_val > 0 else 0
        bar = "█" * bar_len
        result.append("{:<10} | {:<50} {:.4f}".format(label, bar, value))
    
    result.append("=" * 60)
    return "\n".join(result)

# 解析TOP20数据
symbols = []
yields = []
for row in top20_data[:10]:
    if len(row) > 3:
        try:
            symbols.append(row[1])
            yields.append(float(row[3]))
        except:
            pass

chart = ascii_bar_chart(yields, symbols, "TOP 10 高股息股票")

with open("{}/top10_chart.txt".format(output_dir), "w", encoding="utf-8") as f:
    f.write(chart)

print("已保存: {}/top10_chart.txt".format(output_dir))
if yields:
    print("\n" + chart)

print("\n可视化完成: {}".format(output_dir))

