Análisis de Centros Educativos – PySpark (Madrid)

Este proyecto implementa un flujo de análisis con PySpark para identificar los centros educativos más céntricos dentro de cada grupo de titularidad en la Comunidad de Madrid.  
El objetivo es determinar cuál centro sirve mejor como punto de reunión, utilizando sus coordenadas geográficas.


1. Descripción general
-----------------------
El programa lee el archivo CENTROS_EDUCATIVOS_MADRID.json, calcula el promedio de coordenadas (centroide) por grupo centro_titularidad, y determina la distancia euclídea entre cada centro y ese punto promedio.  
Finalmente, identifica el centro más cercano al centroide, que se considera el más céntrico del grupo.


2. Requerimientos
-----------------
Dependencias principales:
- pyspark
- pandas
- python-dotenv

Instalación:
pip install -r requirements.txt


3. Estructura del proyecto
--------------------------
pyspark_centros_madrid/
│
├── data/
│   └── CENTROS_EDUCATIVOS_MADRID.json
│
├── output/
│   ├── centros_mas_centrales.csv
│   ├── centros_mas_centrales.parquet
│   └── centros_mas_centrales.json
│
├── main.py
├── requirements.txt
└── README.txt


4. Ejecución
------------
Desde PowerShell o terminal:
venv\Scripts\activate
python main.py

En Google Colab:
!python main.py


5. Resultados generados
------------------------
El programa exporta un único conjunto de datos con los centros más céntricos por titularidad en tres formatos:

- Parquet: formato comprimido y optimizado para análisis distribuidos (ideal para Databricks o Spark).  
- JSON: formato estructurado, legible e interoperable.  
- CSV (con ‘|’): formato tradicional, útil para análisis manual o carga en herramientas como Excel o Metabase.  

Ruta de exportación: /tmp/ (o output/ en entorno local).


6. Justificación técnica (5.4)
-------------------------------
Se eligió el formato Parquet para almacenar y procesar grandes volúmenes de datos en Databricks por su eficiencia en lectura, compresión y compatibilidad con Spark.  
No se eligieron JSON ni CSV porque requieren más espacio y son más lentos al consultarlos o transformarlos en análisis masivos.


7. Integración sugerida
------------------------
El flujo puede integrarse fácilmente con otros componentes del entorno analítico:
- PostgreSQL: almacenamiento estructurado de resultados.  
- Metabase: visualización de los centros más céntricos.  
- n8n: automatización de cargas y ejecuciones periódicas.


Autor
------
Victor – Ing. Informático  
Proyecto desarrollado como ejercicio de análisis con PySpark y PostgreSQL.
