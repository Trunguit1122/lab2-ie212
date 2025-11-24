from pyspark import SparkContext

# Khởi tạo Spark context
spark_ctx = SparkContext(appName="GenderAnalysis_Task3")

# Hàm tách dữ liệu theo dấu phẩy
def split_by_comma(text):
    return text.split(",")

# Load movies: (MovieID, (Title, Genres))
movies_data = spark_ctx.textFile("./data/movies.txt") \
    .map(split_by_comma) \
    .map(lambda row: (row[0], (row[1], row[2])))

# Load ratings từ 2 files
ratings_data = spark_ctx.textFile("./data/ratings_1.txt") \
    .union(spark_ctx.textFile("./data/ratings_2.txt")) \
    .map(split_by_comma)

# Load users: (UserID, (Gender, Age, Occupation))
users_data = spark_ctx.textFile("./data/users.txt") \
    .map(split_by_comma) \
    .map(lambda row: (row[0], (row[1], row[2], row[3])))

# Join ratings với users để có thông tin giới tính
# Ratings: (UserID, (MovieID, Rating))
ratings_mapped = ratings_data.map(lambda row: (row[0], (row[1], float(row[2]))))
ratings_with_users = ratings_mapped.join(users_data)

# Map dữ liệu để tính toán theo giới tính
# (MovieID, (MaleSum, MaleCount, FemaleSum, FemaleCount))
def map_by_gender(record):
    user_id = record[0]
    movie_id = record[1][0][0]
    rating_val = record[1][0][1]
    gender = record[1][1][0]
    
    # Phân biệt Male và Female
    if gender == 'M':
        return (movie_id, (rating_val, 1, 0.0, 0))
    else:
        return (movie_id, (0.0, 0, rating_val, 1))

# Tính tổng theo giới tính cho mỗi phim
gender_aggregated = ratings_with_users.map(map_by_gender) \
    .reduceByKey(lambda x, y: (x[0]+y[0], x[1]+y[1], x[2]+y[2], x[3]+y[3]))

# Join với movies để lấy tên phim
final_data = gender_aggregated.join(movies_data.map(lambda row: (row[0], row[1][0])))

# Thu thập kết quả
final_results = final_data.collect()

# Ghi ra file
with open("./result/bai3.txt", "w", encoding="utf-8") as output_file:
    for movie_id, (gender_stats, movie_title) in final_results:
        male_sum, male_cnt, female_sum, female_cnt = gender_stats
        
        # Tính trung bình hoặc "NA"
        male_avg = male_sum / male_cnt if male_cnt > 0 else "NA"
        female_avg = female_sum / female_cnt if female_cnt > 0 else "NA"
        
        # Format output
        male_str = f"{male_avg:.2f}" if isinstance(male_avg, float) else male_avg
        female_str = f"{female_avg:.2f}" if isinstance(female_avg, float) else female_avg
        
        output_line = f"{movie_title} - Male_Avg: {male_str}, Female_Avg: {female_str}"
        print(output_line)
        output_file.write(output_line + "\n")

# Stop Spark
spark_ctx.stop()

