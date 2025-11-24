from pyspark import SparkContext

# Tạo Spark context
spark_ctx = SparkContext(appName="AgeGroupAnalysis_Task4")

# Parse line function
def split_by_comma(text):
    return text.split(",")

# Load movies dataset
movies_data = spark_ctx.textFile("./data/movies.txt") \
    .map(split_by_comma) \
    .map(lambda row: (row[0], (row[1], row[2])))

# Load ratings from both files
ratings_data = spark_ctx.textFile("./data/ratings_1.txt") \
    .union(spark_ctx.textFile("./data/ratings_2.txt")) \
    .map(split_by_comma)

# Load users data
users_data = spark_ctx.textFile("./data/users.txt") \
    .map(split_by_comma) \
    .map(lambda row: (row[0], (row[1], row[2], row[3])))

# Join ratings với users: (UserID, (MovieID, Rating))
ratings_with_users = ratings_data.map(lambda row: (row[0], (row[1], float(row[2])))) \
    .join(users_data)

# Hàm xác định nhóm tuổi
def classify_age_group(age_value):
    age_int = int(age_value)
    if age_int < 18:
        return 0
    elif age_int < 35:
        return 1
    elif age_int < 50:
        return 2
    else:
        return 3

# Map dữ liệu theo nhóm tuổi
# Tạo list [Sum0, Cnt0, Sum1, Cnt1, Sum2, Cnt2, Sum3, Cnt3]
def map_age_group_data(record):
    user_id = record[0]
    movie_id = record[1][0][0]
    rating_val = record[1][0][1]
    age = record[1][1][1]
    
    age_group_idx = classify_age_group(age)
    
    # Khởi tạo array với 8 phần tử (4 nhóm x 2 giá trị)
    stats_array = [0.0, 0] * 4
    stats_array[age_group_idx * 2] = rating_val
    stats_array[age_group_idx * 2 + 1] = 1
    
    return (movie_id, stats_array)

# Aggregate data và join với movies
age_group_stats = ratings_with_users.map(map_age_group_data) \
    .reduceByKey(lambda a, b: [x + y for x, y in zip(a, b)]) \
    .join(movies_data.map(lambda row: (row[0], row[1][0])))

# Collect results
all_age_results = age_group_stats.collect()

# Write to file
with open("./result/bai4.txt", "w", encoding="utf-8") as output_file:
    for movie_id, (stats_list, movie_title) in all_age_results:
        age_labels = ["0-18", "18-35", "35-50", "50+"]
        formatted_groups = []
        
        for idx in range(4):
            sum_val = stats_list[idx * 2]
            cnt_val = stats_list[idx * 2 + 1]
            avg_val = f"{sum_val / cnt_val:.2f}" if cnt_val > 0 else "NA"
            formatted_groups.append(f"{age_labels[idx]}: {avg_val}")
        
        output_line = f"{movie_title} - [{', '.join(formatted_groups)}]"
        print(output_line)
        output_file.write(output_line + "\n")

# Stop Spark context
spark_ctx.stop()

