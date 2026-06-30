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
      .groupBy("name", "generation", "set")
      .count()
      .filter(col("count") > 1)
      .orderBy(desc("count"))
      .show(50)

    //convertimos las columnas numericas correctamente


    val dfPokemonNormalizado2 = dfPokemonNormalizado.withColumn(
      "nationalPokedexNumbers",
      when(
        col("nationalPokedexNumbers").isNotNull && length(col("nationalPokedexNumbers")) > 2,
        expr("substring(nationalPokedexNumbers, 2, length(nationalPokedexNumbers)-2)")
      )
    )
    dfPokemonNormalizado2.select("nationalPokedexNumbers").show(false)
    val dfPokemonNormalizado2Renamed = dfPokemonNormalizado2.withColumnRenamed("name", "NameCartas").withColumnRenamed("Generation", "GenerationCartas").withColumnRenamed("HP", "HPCartas")
    val dfPokemonUpdateNormalizadoRenamed = dfPokemonUpdateNormalizado.withColumnRenamed("Name", "NamePokedex")

    val pokemonJoinLeft = dfPokemonNormalizado2Renamed
      .join(dfPokemonUpdateNormalizadoRenamed, dfPokemonNormalizado2Renamed("NameCartas") === dfPokemonUpdateNormalizadoRenamed("NamePokedex"), "left")
    //Analizamos las cartas que no estan en la pokedex


    pokemonJoinLeft
      .filter(col("NamePokedex").isNull)
      .show(false)

    val pokemonJoinRight = dfPokemonNormalizado2Renamed
      .join(dfPokemonUpdateNormalizadoRenamed, dfPokemonNormalizado2Renamed("NameCartas") === dfPokemonUpdateNormalizadoRenamed("NamePokedex"), "right")
    //Analizamos los Pokemon que estan en la Pokedex y no tienen cartas

    pokemonJoinRight
      .filter(col("NameCartas").isNull)
      .show(false)

    //Crear un dataset maestro de Pokemon ==== Hacer un innerJoin

    val pokemonJoinInner = dfPokemonNormalizado2Renamed
      .join(dfPokemonUpdateNormalizadoRenamed, dfPokemonNormalizado2Renamed("NameCartas") === dfPokemonUpdateNormalizadoRenamed("NamePokedex"), "inner")

    pokemonJoinInner.show(false)

    //Top Pokemon por Attack
    dfPokemonUpdateNormalizadoRenamed
      .orderBy(col("Attack").desc)
      .show(10, false)

    //Top Pokemon por Speed
    dfPokemonUpdateNormalizadoRenamed
      .orderBy(col("Speed").desc)
      .show(10, false)


    //comparacion de Pokemon legendario y no legendarios
    //Top Pokemon Legendario por Attack
    dfPokemonUpdateNormalizadoRenamed
      .filter(col("Legendary") === "True")
      .orderBy(col("Attack").desc)
      .show(10, false)

    //Top Pokemon Legendario por Speed
    dfPokemonUpdateNormalizadoRenamed
      .filter(col("Legendary") === "True")
      .orderBy(col("Speed").desc)
      .show(10, false)

    //Top Pokemon NO Legendario por Attack
    dfPokemonUpdateNormalizadoRenamed
      .filter(col("Legendary") === "False")
      .orderBy(col("Attack").desc)
      .show(10, false)

    //Top Pokemon NO Legendario por Speed
    dfPokemonUpdateNormalizadoRenamed
      .filter(col("Legendary") === "False")
      .orderBy(col("Speed").desc)
      .show(10, false)

    pokemonJoinInner
      .groupBy("Generation")
      .agg(
        avg("HP").alias("media_HP"),
        avg("Attack").alias("media_Attack"),
        avg("Defense").alias("media_Defense"),
        avg("Sp_Atk").alias("media_SpAtk"),
        avg("Sp_Def").alias("media_SpDef"),
        avg("Speed").alias("media_Speed"),
        avg("Total").alias("media_Total")
      )
      .orderBy("Generation")
      .show(false)


    pokemonJoinInner
      .withColumn(
        "stat_variance",
        (
          pow(col("HP") - (
            (col("HP") + col("Attack") + col("Defense") + col("Sp_Atk") + col("Sp_Def") + col("Speed")) / 6
            ), 2) +
            pow(col("Attack") - (
              (col("HP") + col("Attack") + col("Defense") + col("Sp_Atk") + col("Sp_Def") + col("Speed")) / 6
              ), 2) +
            pow(col("Defense") - (
              (col("HP") + col("Attack") + col("Defense") + col("Sp_Atk") + col("Sp_Def") + col("Speed")) / 6
              ), 2) +
            pow(col("Sp_Atk") - (
              (col("HP") + col("Attack") + col("Defense") + col("Sp_Atk") + col("Sp_Def") + col("Speed")) / 6
              ), 2) +
            pow(col("Sp_Def") - (
              (col("HP") + col("Attack") + col("Defense") + col("Sp_Atk") + col("Sp_Def") + col("Speed")) / 6
              ), 2) +
            pow(col("Speed") - (
              (col("HP") + col("Attack") + col("Defense") + col("Sp_Atk") + col("Sp_Def") + col("Speed")) / 6
              ), 2)
          ) / 6
      )
      .select("NameCartas", "GenerationCartas", "stat_variance")
      .orderBy(col("stat_variance").desc)
      .show(false)

    pokemonJoinInner
      .groupBy("NameCartas")
      .count()
      .orderBy(col("count").desc)
      .show(false)


    pokemonJoinInner
      .groupBy("rarity")
      .count()
      .orderBy(col("count").desc)
      .show(false)


    pokemonJoinInner
      .withColumn(
        "num_attacks",
        (
          length(col("attacks")) -
            length(regexp_replace(col("attacks"), "name", ""))
          ) / length(lit("name"))
      )
      .select("NameCartas", "GenerationCartas", "num_attacks")
      .orderBy(col("num_attacks").asc)
      .show(false)

    pokemonJoinInner
      .filter(col("attacks").isNull)
      .select("NameCartas", "GenerationCartas", "attacks")
      .show(false)

    pokemonJoinInner
      .filter(
        col("attacks").contains("'damage': ''") ||
          col("attacks").contains("'damage': null") ||
          col("attacks").contains("'damage': '0'")
      )
      .select("NameCartas", "GenerationCartas", "attacks")
      .show(false)

    pokemonJoinInner
      .withColumn("damages_array", expr("regexp_extract_all(attacks, \"'damage': '(\\\\d+)\", 1)"))
      .withColumn("damage", explode(col("damages_array")))
      .withColumn("damage", col("damage").cast("Double"))
      .groupBy("rarity").agg(avg("damage").alias("media_damage")).show()

    pokemonJoinInner
      .withColumn("attacks_names", expr("regexp_extract_all(attacks, \"'name': '([^']+)'\", 1)"))
      .withColumn("attack_name", explode(col("attacks_names")))
      .select("NameCartas", "rarity", "attack_name")
      .show(false)


    dfPokemonNormalizado2Renamed
      // extraemos arrays de nombres y daños
      .withColumn("names_array",
        expr("regexp_extract_all(attacks, \"'name': '([^']+)'\", 1)")
      )
      .withColumn("damages_array",
        expr("regexp_extract_all(attacks, \"'damage': '(\\\\d+)\", 1)")
      )

      // emparejamos nombre y daño por posición
      .withColumn("attacks_zipped", arrays_zip(col("names_array"), col("damages_array")))

      // una fila por ataque, con nombre y daño alineados
      .withColumn("attack", explode(col("attacks_zipped")))
      .withColumn("attack_name", col("attack.names_array"))
      .withColumn("attack_damage", col("attack.damages_array").cast("int"))

      // agrupamos por carta y nos quedamos con el ataque de mayor daño
      .groupBy("NameCartas", "rarity")
      .agg(
        max(struct(col("attack_damage"), col("attack_name"))).alias("best_attack")
      )

      // desglosamos el struct
      .select(
        col("NameCartas"),
        col("rarity"),
        col("best_attack.attack_name").alias("attack_name"),
        col("best_attack.attack_damage").alias("attack_damage")
      )
      .orderBy(col("attack_damage").desc)
      .show(false)





    dfPokemonNormalizado2Renamed
      // extraemos arrays de nombres y daños
      .withColumn("names_array",
        expr("regexp_extract_all(attacks, \"'name': '([^']+)'\", 1)")
      )
      .withColumn("damages_array",
        expr("regexp_extract_all(attacks, \"'damage': '(\\\\d+)\", 1)")
      )

      // emparejamos nombre y daño por posición
      .withColumn("attacks_zipped", arrays_zip(col("names_array"), col("damages_array")))

      // una fila por ataque, con nombre y daño alineados
      .withColumn("attack", explode(col("attacks_zipped")))
      .withColumn("attack_name", col("attack.names_array"))
      .withColumn("attack_damage", col("attack.damages_array").cast("int"))

      // agrupamos por carta y calculamos el daño medio
      .groupBy("NameCartas", "rarity")
      .agg(
        avg(col("attack_damage")).alias("avg_damage")
      )

      .orderBy(col("avg_damage").desc)
      .show(false)


    val dfMaxDamagePorCarta =
      pokemonJoinInner
        .withColumn("damages_array",
          expr("regexp_extract_all(attacks, \"'damage': '(\\\\d+)\", 1)")
        )
        .withColumn("damage_raw", explode(col("damages_array")))
        .withColumn("attack_damage", col("damage_raw").cast("int"))
        .groupBy("NameCartas", "type_1", "type_2")
        .agg(max(col("attack_damage")).alias("max_damage"))

    val dfTiposSeparados =
      dfMaxDamagePorCarta
        .withColumn("types", array(col("type_1"), col("type_2")))
        .withColumn("type", explode(col("types")))
        .filter(col("type").isNotNull)

    val dfMaxDamagePorTipo =
      dfTiposSeparados
        .groupBy("type")
        .agg(max(col("max_damage")).alias("max_damage_por_tipo"))
        .orderBy(col("max_damage_por_tipo").desc)


    dfMaxDamagePorTipo.show(false)




  }


}
