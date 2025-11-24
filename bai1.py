from pyspark import SparkContext

# Khởi tạo SparkContext
spark_ctx = SparkContext(appName="MovieRatingAnalysis_Task1")

# Hàm phân tách dữ liệu
def split_by_comma(text):
    return text.split(",")

# Đọc dữ liệu phim và chuyển thành RDD
movies_data = spark_ctx.textFile("./data/movies.txt") \
    .map(split_by_comma) \
    .map(lambda row: (row[0], (row[1], row[2])))

# Đọc dữ liệu ratings từ 2 file và gộp lại
ratings_data = spark_ctx.textFile("./data/ratings_1.txt") \
    .union(spark_ctx.textFile("./data/ratings_2.txt")) \
    .map(split_by_comma)

# Tính tổng điểm và số lượng rating cho mỗi phim
# Chuyển về dạng (MovieID, (TotalScore, Count))
movie_score_count = ratings_data.map(lambda row: (row[1], (float(row[2]), 1))) \
    .reduceByKey(lambda x, y: (x[0] + y[0], x[1] + y[1]))

# Join với movies để lấy thông tin phim
# Kết quả: (MovieID, ((TotalScore, Count), (Title, Genres)))
movies_with_ratings = movie_score_count.join(movies_data)

# Tính rating trung bình: (Title, AvgRating, TotalCount)
average_ratings_rdd = movies_with_ratings.map(
    lambda item: (item[1][1][0], item[1][0][0] / item[1][0][1], item[1][0][1])
)

# Thu thập tất cả kết quả
all_results = average_ratings_rdd.collect()

# Ghi kết quả ra file
with open("./result/bai1.txt", "w", encoding="utf-8") as output_file:
    for movie_title, avg_score, rating_count in all_results:
        output_line = f"{movie_title} AverageRating: {avg_score:.2f} (TotalRatings: {int(rating_count)})"
        print(output_line)
        output_file.write(output_line + "\n")
    
    # Tìm phim có rating cao nhất với ít nhất 5 đánh giá
    top_rated_movie = average_ratings_rdd.filter(lambda item: item[2] >= 5) \
        .max(key=lambda item: item[1]) 
    
    summary_line = f"\n{top_rated_movie[0]} is the highest rated movie with an average rating of {top_rated_movie[1]:.2f} among movies with at least 5 ratings."
    print(summary_line)
    output_file.write(summary_line + "\n")

# Dừng SparkContext
spark_ctx.stop()

