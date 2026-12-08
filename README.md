# Análisis de atenciones médicas | Apache Spark

Proyecto académico de procesamiento de datos con Python y PySpark.

## Objetivo
Analizar el volumen de atenciones por rango etario, diagnóstico, periodo, departamento y tipo de profesional.

El ejercicio original procesó 407 371 registros y 39 columnas. La demostración pública usa exclusivamente datos sintéticos generados por código; no contiene registros médicos originales ni identificadores personales.

## Tecnologías
Python · PySpark · Spark SQL · funciones de ventana · CSV · Matplotlib.

## Ejecución
Instalar Python, Java compatible con la versión de Spark y las dependencias:
```bash
python -m pip install -r requirements.txt
python generar_demo.py
python procesamiento.py
```

El script genera agregaciones CSV en `resultados/` y un gráfico por rango etario. El ejemplo público es una adaptación compacta del notebook académico, no una copia exacta. Los resultados sintéticos no describen la salud de la población peruana. Los tipos de profesional no equivalen necesariamente a especialidades médicas.

## Autor
Gonzalo Correa Arenas — proyecto académico.
