from pyspark import SparkContext

# Khởi tạo context
spark_ctx = SparkContext(appName="GenreRatingAnalysis_Task2")

# Parse một dòng dữ liệu
def split_by_comma(text):
    return text.split(",")

# Load movies và tạo map (MovieID -> (Title, Genres))
movies_data = spark_ctx.textFile("./data/movies.txt") \
    .map(split_by_comma) \
    .map(lambda row: (row[0], (row[1], row[2])))

# Load ratings từ 2 files
ratings_data = spark_ctx.textFile("./data/ratings_1.txt") \
    .union(spark_ctx.textFile("./data/ratings_2.txt")) \
    .map(split_by_comma)

# Join ratings với movies để có cả thể loại
# Tạo map (MovieID -> Rating) và join với (MovieID -> Genres)
ratings_with_genre_info = ratings_data.map(lambda row: (row[1], float(row[2]))) \
    .join(movies_data.map(lambda row: (row[0], row[1][1])))

# Hàm tách thể loại và tạo cặp (Genre, (Rating, 1))
def split_genres(record):
    movie_id = record[0]
    rating_value = record[1][0]
    genres_string = record[1][1]
    genre_list = genres_string.split("|")
    
    # Trả về danh sách các cặp (Genre, (Rating, 1))
    result = []
    for g in genre_list:
        result.append((g, (rating_value, 1)))
    return result

# Tính tổng và trung bình cho mỗi thể loại
genre_analytics = ratings_with_genre_info.flatMap(split_genres) \
    .reduceByKey(lambda x, y: (x[0] + y[0], x[1] + y[1])) \
    .mapValues(lambda data: (data[0] / data[1], data[1]))

# Lấy tất cả kết quả
all_genre_stats = genre_analytics.collect()

# Ghi ra file
with open("./result/bai2.txt", "w", encoding="utf-8") as output_file:
    for genre_name, (avg_rating, total_count) in all_genre_stats:
        output_line = f"{genre_name} - AverageRating: {avg_rating:.2f} (TotalRatings: {int(total_count)})"
        print(output_line)
        output_file.write(output_line + "\n")

# Dừng Spark
spark_ctx.stop()

