"""Compact, privacy-safe adaptation of the academic PySpark notebook."""
import csv
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

def main():
    spark = SparkSession.builder.appName("BigDataSaludDemo").master("local[*]").getOrCreate()
    try:
        raw = spark.read.option("header", True).option("sep", ";").csv("data/atenciones_sinteticas.csv")
        df = raw.select(
            F.col("VFECNACPAC_ATE").alias("nacimiento"),
            F.col("VFECPRES_ATE").alias("atencion"),
            F.upper(F.trim(F.col("VPRIDIAGCIE_ATE"))).alias("diagnostico"),
            F.col("VUBIGEOIPRESS_ATE").alias("ubigeo"),
            F.col("VTITPRORESPRES_ATE").alias("tipo_profesional"),
        )
        for col in df.columns:
            print(col, "missing:", df.filter(F.col(col).isNull() | (F.trim(F.col(col)) == "")).count())
        df = df.withColumn("nacimiento", F.try_to_timestamp("nacimiento", F.lit("yyyyMMdd")).cast("date")).withColumn("atencion", F.try_to_timestamp("atencion", F.lit("yyyyMMdd")).cast("date"))
        df = df.withColumn("edad", F.floor(F.months_between("atencion", "nacimiento") / 12))
        valid = df.filter(F.col("edad").between(0,120))
        print("Total:", raw.count(), "valid ages:", valid.count())
        age = F.col("edad")
        valid = valid.withColumn("rango_edad", F.when(age < 12,"01. 0-11").when(age < 18,"02. 12-17").when(age < 30,"03. 18-29").when(age < 45,"04. 30-44").when(age < 60,"05. 45-59").otherwise("06. 60+"))
        names = ["Amazonas","Áncash","Apurímac","Arequipa","Ayacucho","Cajamarca","Callao","Cusco","Huancavelica","Huánuco","Ica","Junín","La Libertad","Lambayeque","Lima","Loreto","Madre de Dios","Moquegua","Pasco","Piura","Puno","San Martín","Tacna","Tumbes","Ucayali"]
        mapping = F.create_map(*[F.lit(v) for i,n in enumerate(names,1) for v in (f"{i:02d}",n)])
        df = df.withColumn("departamento", F.coalesce(F.element_at(mapping,F.substring("ubigeo",1,2)),F.lit("No identificado")))
        def counts(frame, *cols):
            return frame.groupBy(*cols).count().withColumnRenamed("count","total_atenciones").orderBy(F.desc("total_atenciones"), *cols)
        diag = df.filter(F.col("diagnostico").isNotNull() & (F.col("diagnostico") != ""))
        ranked = counts(diag.filter(F.col("departamento") != "No identificado"),"departamento","diagnostico")
        window = Window.partitionBy("departamento").orderBy(F.desc("total_atenciones"),F.asc("diagnostico"))
        top = ranked.withColumn("posicion",F.row_number().over(window)).filter(F.col("posicion") <= 5).orderBy("departamento","posicion")
        outputs = {
            "atenciones_edad":counts(valid,"rango_edad"),
            "diagnosticos":counts(diag,"diagnostico"),
            "atenciones_departamento":counts(df,"departamento"),
            "atenciones_mes":counts(df.filter(F.col("atencion").isNotNull()).withColumn("periodo",F.date_format("atencion","yyyy-MM")),"periodo"),
            "diagnosticos_departamento":top,
            "tipos_profesionales":counts(df,"tipo_profesional"),
        }
        dest = Path("resultados")
        dest.mkdir(exist_ok=True)
        for name, table in outputs.items():
            with (dest / f"{name}.csv").open("w",newline="",encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(table.columns)
                writer.writerows(list(row) for row in table.toLocalIterator())
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        rows = outputs["atenciones_edad"].orderBy("rango_edad").collect()
        plt.bar([r.rango_edad for r in rows],[r.total_atenciones for r in rows])
        plt.title("Atenciones sintéticas por edad")
        plt.xticks(rotation=25)
        plt.tight_layout()
        plt.savefig(dest / "atenciones_edad.png")
        plt.close()
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
