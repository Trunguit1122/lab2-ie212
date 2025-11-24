from pyspark import SparkContext

# Khởi tạo Spark
spark_ctx = SparkContext(appName="OccupationAnalysis_Task5")

# Hàm parse dữ liệu
def split_by_comma(text):
    return text.split(",") 

# Load users: (UserID, (Gender, Age, OccupationID))
users_data = spark_ctx.textFile("./data/users.txt") \
    .map(split_by_comma) \
    .map(lambda row: (row[0], (row[1], row[2], row[3])))

# Load ratings từ cả 2 files
ratings_data = spark_ctx.textFile("./data/ratings_1.txt") \
    .union(spark_ctx.textFile("./data/ratings_2.txt")) \
    .map(split_by_comma)

# Load occupations: (OccupationID, OccupationName)
occupations_data = spark_ctx.textFile("./data/occupation.txt") \
    .map(split_by_comma) \
    .map(lambda row: (row[0], row[1]))

# Lấy mapping UserID -> OccupationID
user_occupation_map = users_data.map(lambda row: (row[0], row[1][2])) 

# Map ratings về (UserID, Rating)
ratings_by_user = ratings_data.map(lambda row: (row[0], float(row[2])))

# Join để có (UserID, (Rating, OccupationID))
# Sau đó map về (OccupationID, (Rating, 1))
occupation_ratings = ratings_by_user.join(user_occupation_map) \
    .map(lambda row: (row[1][1], (row[1][0], 1))) \
    .reduceByKey(lambda x, y: (x[0] + y[0], x[1] + y[1]))

# Join với occupation names
final_occupation_data = occupation_ratings.join(occupations_data)

# Collect results
all_occupation_results = final_occupation_data.collect()

print(f"Total records found: {len(all_occupation_results)}")

# Write output
with open("./result/bai5.txt", "w", encoding="utf-8") as output_file:
    for occ_id, ((sum_ratings, count_ratings), occ_name) in all_occupation_results:
        avg_rating = sum_ratings / count_ratings
        output_line = f"{occ_name} - AverageRating: {avg_rating:.2f} (TotalRatings: {int(count_ratings)})"
        print(output_line)
        output_file.write(output_line + "\n")

# Dừng Spark
spark_ctx.stop()

