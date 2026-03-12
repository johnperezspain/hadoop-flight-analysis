# Análisis de vuelos con Apache Hadoop

Proyecto académico (Tokio School).  
Análisis de datos de vuelos utilizando el ecosistema **Apache Hadoop**: HDFS, MapReduce, Hive, Sqoop y Spark.

---

## Tecnologías

- Apache Hadoop
- HDFS
- MapReduce (Java)
- Hive
- Sqoop
- Apache Spark
- Zeppelin
- PostgreSQL

---

## Contenido

- memoria_proyecto_final_vuelo.pdf — documentación del proyecto  
- code_mapreduce/ — implementación MapReduce en Java  
- notebook_spark/ — análisis con Spark DataFrames  

---

## Dataset

Dataset de **~200.000 registros de vuelos** almacenados en formato CSV en **HDFS**.

Variables principales:

- compañía aérea
- modelo de avión
- año de fabricación
- aeropuerto
- fecha del vuelo

---

## Análisis realizado

- conteo distribuido de vuelos por compañía con **MapReduce**
- consultas analíticas con **Hive**
- exportación de datos a **PostgreSQL mediante Sqoop**
- análisis exploratorio con **Spark DataFrames**

---

## Resultados

- identificación de la **compañía con mayor número de vuelos**
- detección del **avión más antiguo (32 años)**
- media de **~722 vuelos/día desde McCarran International**

---

## Nota

Por tamaño/licencia el dataset original no se incluye en el repositorio.
