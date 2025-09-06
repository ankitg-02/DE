import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object Main {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Retail ETL Pipeline")
      .master("local[*]")
      .getOrCreate()

    val sc= spark.sparkContext

    sc.setLogLevel("ERROR")
    sc.setLogLevel("INFO")
    // Step 1: Extract
    val df = spark.read.option("header", "true").option("inferSchema", "true")
      .csv("data/retail_sales_dataset.csv")

    df.printSchema()
    df.createTempView("df_view")

    val df_show=spark.sql("select * from df_view limit 10")
    df_show.show()

    val distinct_product_category=df.select("Product Category").distinct()
    distinct_product_category.show()

    val total_amount=spark.sql("SELECT SUM(`Total Amount`) as total_sum FROM df_view")
    total_amount.show()

    val avg_amount=spark.sql("SELECT AVG(`Total Amount`) as total_sum FROM df_view")
    avg_amount.show()

    val groupby_data = spark.sql(
      """SELECT `Product Category`,
        |       COUNT(`Transaction ID`) AS total_transactions,
        |       SUM(`Total Amount`) AS total_amount,
        |       AVG(`Total Amount`) AS avg_amount
        |FROM df_view
        |GROUP BY `Product Category`
        |ORDER BY total_transactions DESC""".stripMargin)

    groupby_data.show()

    sc.stop()
  }
}
