package com.Pokemon

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.Column

object Main {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("MiSpark")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val customSchema = StructType(Array(
      StructField("id", StringType, nullable = true),
      StructField("set", StringType, nullable = true),
      StructField("series", StringType, nullable = true),
      StructField("publisher", StringType, nullable = true),
      StructField("generation", StringType, nullable = true),
      StructField("release_date", StringType, nullable = true),
      StructField("artist", StringType, nullable = true),
      StructField("name", StringType, nullable = true),
      StructField("set_num", IntegerType, nullable = true),
      StructField("types", StringType, nullable = true),
      StructField("supertype", StringType, nullable = true),
      StructField("subtypes", StringType, nullable = true),
      StructField("level", IntegerType, nullable = true),
      StructField("hp", IntegerType, nullable = true),
      StructField("evolvesFrom", StringType, nullable = true),
      StructField("evolvesTo", StringType, nullable = true),
      StructField("abilities", StringType, nullable = true),
      StructField("attacks", StringType, nullable = true),
      StructField("weaknesses", StringType, nullable = true),
      StructField("retreatCost", StringType, nullable = true),
      StructField("convertedRetreatCost", IntegerType, nullable = true),
      StructField("rarity", StringType, nullable = true),
      StructField("flavorText", StringType, nullable = true),
      StructField("nationalPokedexNumbers", StringType, nullable = true),
      StructField("legalities", StringType, nullable = true),
      StructField("resistances", StringType, nullable = true),
      StructField("rules", StringType, nullable = true),
      StructField("regulationMark", StringType, nullable = true),
      StructField("ancientTrait", StringType, nullable = true)
    ))


    val customSchemaUpdated = StructType(Array(
      StructField("#", IntegerType, nullable = true),
      StructField("Name", StringType, nullable = true),
      StructField("Type_1", StringType, nullable = true),
      StructField("Type_2", StringType, nullable = true),
      StructField("HP", IntegerType, nullable = true),
      StructField("Attack", IntegerType, nullable = true),
      StructField("Defense", IntegerType, nullable = true),
      StructField("Sp_Atk", IntegerType, nullable = true),
      StructField("Sp_Def", IntegerType, nullable = true),
      StructField("Speed", IntegerType, nullable = true),
      StructField("Generation", IntegerType, nullable = true),
      StructField("Legendary", StringType, nullable = true),
      StructField("Total", IntegerType, nullable = true)
    ))


    val dfPokemon = spark.read
      .option("header", "true")
      .schema(customSchema)
      .option("multiLine", "true")
      .option("escape", "\"")
      .csv("/C:/Users/alvaro.ortega/Downloads/pokemon.csv")

    dfPokemon.show(10)

    val dfPokemon_update = spark.read
      .option("header", "true")
      .option("multiLine", "true")
      .option("escape", "\"")
      .schema(customSchemaUpdated)
      .csv("/C:/Users/alvaro.ortega/Downloads/pokemon_update.csv")

    dfPokemon_update.show(10)

    println("========================================================")
    val lineasPokemon = dfPokemon.count()
    val columnasPokemon = dfPokemon.columns.length
    println(s"Lineas de Pokemon: $lineasPokemon              Columnas de Pokemon: $columnasPokemon ")

    val lineasPokemonUpdate = dfPokemon_update.count()
    val columnasPokemonUpdate = dfPokemon_update.columns.length
    println(s"Lineas de Pokemon_Update: $lineasPokemonUpdate      Columnas de Pokemon_Update: $columnasPokemonUpdate ")

    println("========================================================\n\n")
    //CONTAMOS NULOS DE LAS COLUMNAS DE LAS DOS TABLAS
    var dfaMostrarPokemon = dfPokemon.limit(1)
    var dfaMostrarPokemonUpdate = dfPokemon_update.limit(1)

    for (columna <- dfPokemon.columns) {
      val cuantos = dfPokemon.filter(col(columna).isNull).count()
      dfaMostrarPokemon = dfaMostrarPokemon.withColumn(columna, lit(cuantos))

    }

    for (columna <- dfPokemon_update.columns) {
      val cuantos = dfPokemon_update.filter(col(columna).isNull).count()
      dfaMostrarPokemonUpdate = dfaMostrarPokemonUpdate.withColumn(columna, lit(cuantos))
    }

    dfaMostrarPokemon.show()
    dfaMostrarPokemonUpdate.show()
    //VEMOS DONDE HAY ARRAYS DE JSON Y DONDE HAY SOLO JSON
    val expArrays: Seq[Column] =
      dfPokemon.columns.map { c =>
        sum(
          when(trim(col(c)).startsWith("[{"), 1).otherwise(0)
        ).alias(c)
      }
    val exprObjetos: Seq[Column] = dfPokemon.columns.map { c =>
      sum(
        when(trim(col(c)).startsWith("{"), 1).otherwise(0)
      ).alias(c)
    }
    val filaArrays = dfPokemon.select(expArrays: _*)
    val filaObjetos = dfPokemon.select(exprObjetos: _*)
    val tablaFinal = filaArrays.union(filaObjetos)
    println("Tabla: Pokemon\n NombreColumna =>\n ArraysJson =>\n Json =>")
    tablaFinal.show(false)

    //CLAVES DE LAS TABLAS

    println("Las claves de la tabla Pokemon son:\n" +
      "id\n" +
      "Name+Set")
    println("Las claves de la tabla Pokemon_Update son:\n" +
      "#\n" +
      "Name+Generation")

    //NORMALIZAR LOS NOMBRES DE LOS POKEMONS eliminando ESPACIOS, SIMBOLOS Y MAYUSCULAS
    val dfPokemonNormalizado = dfPokemon.withColumn("name", regexp_replace(translate(col("name"), "áéíóúÁÉÍÓÚñÑ ", "aeiouAEIOUnN"), "[^A-Za-z0-9]", ""))

    dfPokemonNormalizado.show(20)
    val dfPokemonUpdateNormalizado = dfPokemon_update.withColumn("name", regexp_replace(translate(col("name"), "áéíóúÁÉÍÓÚñÑ ", "aeiouAEIOUnN"), "[^A-Za-z0-9]", ""))

    dfPokemonUpdateNormalizado
      .groupBy("Name")
      .count()
      .filter(col("count") > 1)
      .orderBy(desc("count"))
      .show(false)


    dfPokemonNormalizado
      .groupBy("name", "generation", "set", "level")
      .count()
      .filter(col("count") > 1)
      .orderBy(desc("count"))
      .show(50)

    //convertimos las columnas numericas correctamente


    val df2 = dfPokemon.withColumn(
      "nationalPokedexNumbers",
      when(
        col("nationalPokedexNumbers").isNotNull && length(col("nationalPokedexNumbers")) > 2,
        expr("substring(nationalPokedexNumbers, 2, length(nationalPokedexNumbers)-2)")
      )
    )
    df2.select("nationalPokedexNumbers").show(false)


  }


}
