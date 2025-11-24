import datetime
from pyspark import SparkContext

# Tạo Spark context
spark_ctx = SparkContext(appName="TimeAnalysis_Task6")

# Parse function
def split_by_comma(text):
    return text.split(",")

# Load ratings data từ cả 2 files
ratings_data = spark_ctx.textFile("./data/ratings_1.txt") \
    .union(spark_ctx.textFile("./data/ratings_2.txt")) \
    .map(split_by_comma)

# Hàm chuyển timestamp thành năm
def get_year_from_timestamp(timestamp_str):
    timestamp_int = int(timestamp_str)
    date_obj = datetime.datetime.fromtimestamp(timestamp_int)
    return date_obj.year

# Map về (Year, (Rating, 1)) và tính tổng theo năm
yearly_statistics = ratings_data.map(
    lambda row: (get_year_from_timestamp(row[3]), (float(row[2]), 1))
) \
    .reduceByKey(lambda x, y: (x[0] + y[0], x[1] + y[1])) \
    .sortByKey()

# Collect all years data
all_years_data = yearly_statistics.collect()

# Write to output file
with open("./result/bai6.txt", "w", encoding="utf-8") as output_file:
    for year_value, (sum_ratings, count_ratings) in all_years_data:
        avg_rating = sum_ratings / count_ratings
        output_line = f"{year_value} - TotalRatings: {int(count_ratings)}, AverageRating: {avg_rating:.2f}"
        output_file.write(output_line + "\n")

# Stop Spark context
spark_ctx.stop()

