package com.Conciertos

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.types.{DateType, IntegerType, LongType, StringType, StructField, StructType}
import org.apache.spark.sql.functions._



object Main {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("MiSpark")
      .master("local[*]")
      .getOrCreate()


    val customSchema = StructType(Array(
      StructField("Rank", IntegerType, nullable = false),
      StructField("Peak", StringType, nullable = false),
      StructField("All_Time_Peak", StringType, nullable = true),
      StructField("Actual_gross", StringType, nullable = true),
      StructField("Adjusted_gross", StringType, nullable = false),
      StructField("Artist", StringType, nullable = true),
      StructField("Tour_Title", StringType, nullable = false),
      StructField("Year_S", StringType, nullable = false),
      StructField("Shows", IntegerType, nullable = false),
      StructField("Average_gross", StringType, nullable = false),
      StructField("Ref", StringType, nullable = false)
    ))

    //try {
      val PrimerDF =spark.read
        .option("header", "true")
        .schema(customSchema)
        .option("mode", "DROPMALFORMED")
        .csv("/C:/Users/alvaro.ortega/Downloads/conciertos.csv")
        .select("Rank", "Peak", "All_Time_Peak", "Actual_gross", "Adjusted_gross", "Artist", "Tour_Title", "Year_S", "Shows", "Average_gross", "Ref")
   /* } catch {
      case e: Exception =>
        println(s"Error leyendo el CSV: ${e.getMessage}")
        spark.emptyDataFrame
    }*/

    PrimerDF.show(10)


    //csv leido, falta parsearlo bien para quitar los caracteres que estorvan
    def limpiarColumna(c: Column): Column = {
      val sinAcentos = translate(
        c, "áéíóúÁÉÍÓÚñÑ", "aeiouAEIOUnN"
      )
      regexp_replace(sinAcentos,"[^A-Za-z0-9 ]", " ")
    }

    //limpiamos las columnas que deben de cambiarse
    val dfLimpio = PrimerDF
      .withColumn("Peak", limpiarColumna(col("Peak")))
      .withColumn("All_Time_Peak", limpiarColumna(col("All_Time_Peak")))
      .withColumn("Actual_gross", substring(col("Actual_gross"),2,11))//hay que cambiarlo
      .withColumn("Adjusted_gross", substring(col("Adjusted_gross"),2,11))//hay que cambiarlo
      .withColumn("Tour_Title", limpiarColumna(col("Tour_Title")))
      .withColumn("Year_S", limpiarColumna(col("Year_S")))
      .withColumn("Average_gross", limpiarColumna(col("Average_gross")))
      .withColumn("Ref", limpiarColumna(col("Ref")))

    val dfconint = dfLimpio
      .withColumn("Actual_gross",regexp_replace(col("Actual_gross"), ",", "").cast(IntegerType))
      .withColumn("Adjusted_gross",regexp_replace(col("Adjusted_gross"), ",", "").cast(IntegerType))

    dfLimpio.show(10)
    //Cogemos la primera fecha de la columna y le cambiamos el nombre
    val dfyear= dfconint.withColumn("Year",substring(col("Year_S"),1,4)).drop("Year_S")
    dfyear.show(10)

    //Borramos columna Peak
    val dfSinPeak = dfyear.drop("Peak")
    dfSinPeak.show(10)

    val dfSinCorchetes = dfSinPeak.withColumn("All_Time_Peak",split(col("All_Time_Peak")," ")(0))
    dfSinCorchetes.show(10)

    val dfConDIFF = dfSinCorchetes.withColumn("Diff_Gross",col("Adjusted_gross")-col("Actual_gross"))
    dfConDIFF.show(10)


    val dfNum= dfConDIFF.withColumn("Actual_gross",col("Actual_gross").cast(IntegerType))
    val sumPorArtista = dfNum.groupBy("Artist").agg(sum(col("Actual_gross").cast(IntegerType)).alias("Total_Actual_gross"))

    val dfConSumatorio = dfNum.join(sumPorArtista,Seq("Artist"),"left")
    dfConSumatorio.show(20)

    dfConSumatorio.orderBy(col("Total_Actual_gross").desc).show(20)






  }

}
