# Detección de fraude en tiempo real con Kafka y Spark Structured Streaming
## Trabajo Fin de Master
### María Aparicio Castellanos


Este proyecto implementa un pipeline de streaming para detección de fraude en tiempo real sobre transacciones bancarias usando:
- **Apache Kafka** como sistema de mensajería distribuido.
- **Apache Spark Structured Streaming** como motor de procesamiento en tiempo real.
- **Machine Learning** como base del modelo de riesgo.
- **MongoDB** como almacenamiento no estructurado de las transacciones completas.
- **PostgreSQL** como almacenamiento estructurado para analítica.
- **Power BI** para la visualización en tiempo real.
- **Docker** para orquestar la infraestructura.

## Requisitos previos
En el dispositivo en el que se vaya a ejecutar el proyecto, necesitaremos:
- **Docker**
- **Docker Compose**
- **Ubuntu** (recomendado)
- **Python 3.10** para producir los mensajes
- **Power BI Desktop**
El resto de dependencias se instalan de forma automática.

## Puesta en marcha

Para inicializar el proyecto, sólo hace falta dar permisos de ejecución:
```
chmod +x setup.sh run_spark_streaming.sh run_kafka_producer.sh shutdown.sh
```
tener Docker y ejecutar el script:
```
./setup.sh
```
Este script elimina contenedores antiguos y arranca el entorno de streaming, levantando el entorno en Docker y creando el topic *transactions* en Kafka en el que se generarán los mensajes.\
También instala las dependencias de Python que necesitaremos en el contenedor de Spark y muestra que todos los contenedores están activos, validando la conectividad.\
Por último, genera la tabla y las vistas para poder visualizar los Dashboards de Power BI.

## Procesamiento en streaming con Spark
Con la ejecución del siguiente script en otra terminal:
````
./run_spark_streaming.sh 
````
entraremos al contenedor de Spark, crearemos el directorio Ivy temporal, conectamos Spark a Kafka y ejecutamos el fichero *spark_streaming_transactions.py*.\
En este fichero configuramos tanto MongoDB como PostgresSQL, leemos el topic *transactions* desde Kafka y enriquecemos los datos, 
actualizando la fecha del dataset a una fecha actual y aumentando de forma realista la probabilidad de fraude, insertando posteriormente las 
transacciones completas en MongoDB y seleccionando las columnas clave en PostgreSQL, para posteriormente consumirlo en Power BI.\
Spark queda escuchando continuamente hasta que se detiene con **CTRL + C**

## Generación de transacciones con Kafka
De forma paralela, en otro terminal, ejecutar:
````
./run_kafka_producer.sh
````
Este script entra en el contenedor de Spark y activa el entorno virtual .venv, lee el dataset *full_transactions.parquet* y envía mensajes de forma continua al topic transactions.\
En la consola se verán los números de mensajes que se han enviado cada 1000 eventos.\
Se detiene también ejecutando **CTRL + C**.

## Visualización de resultados
Para la visualización, el proyecto contiene el archivo **fraud_detection_dashboard.pbix**, que contiene dos páginas:
1. Estadísticas en tiempo real
    Aquí encontramos el total de las transacciones desde el inicio de la ejecución, el total de fraudes, porcentaje de fraude
    y riesgo medio.\Además, localizamos también un gráfico de fraudes por país, un panel de alertas actualizado con los últimos
    registros y un filtro por país para transacciones concretas.
    
2. Tendencias
    En esta página tenemos un gráfico con los fraudes por minuto, el % de fraude en el tiempo comparado con el 2% previsto y 
    el riesgo medio por minuto.

**Conexión con el dashboard**
Al abrir el .pbix, si Power BI pide credenciales de PostgreSQL, indicar:
```
Servidor: localhost
Base de datos: frauddb
Método: Basic
Usuario: frauduser
Contraseña: fraudpass
```
y seleccionar DirectQuery.

## Detención del entorno
Para detener el entorno de Docker y eliminar los volúmenes, sólo hay que ejecutar
````
./shutdown.sh
````
y con esto se detendrá el entorno completo.