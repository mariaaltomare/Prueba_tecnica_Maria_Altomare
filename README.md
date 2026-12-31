# Prueba_tecnica_Maria_Altomare

Prueba técnica · Pipeline de datos con Python, BigQuery y Airflow
Este proyecto extrae 100 publicaciones de la API pública de JSONPlaceholder, las carga en BigQuery y transforma los datos mediante SQL. También incluye el DAG test solicitado en el ejercicio y un DAG adicional que automatiza el pipeline completo.
Python y BigQuery
- [api_client.py](api_client.py) consulta el endpoint /posts de JSONPlaceholder.
- [load_posts.py](load_posts.py) carga las publicaciones en SANDBOX_PRUEBA_TECNICA.posts con un esquema explícito. Cada carga reemplaza la tabla de origen con la última descarga completa.
- [transform.sql](sql/transform.sql) elimina posibles duplicados de la entrada, añade la fecha actual en UTC y ejecuta un único MERGE en INTEGRATION.integration_prueba_tecnica.
La transformación usa id + fecha_transformacion como clave. El id viene de la API. Si se repite el MERGE con los mismos datos el mismo día UTC, la tabla conserva el mismo resultado. En la prueba se verificaron 100 filas con 100 IDs distintos y una repetición del MERGE que afectó 0 filas.
DAGs de Airflow
DAG	Qué hace
[test](dags/test_dag.py)	Ejercicio del enunciado. Se programa a las 03:00 UTC, incluye las tareas start y end, hace que cada tarea par dependa de todas las impares y ejecuta TimeDiff, que registra la diferencia entre una fecha de referencia y la hora de ejecución.
[pipeline_bigquery](dags/pipeline_bigquery.py)	DAG adicional. cargar_posts ejecuta el script de Python en el entorno de Airflow. Si la carga termina correctamente, transformar_posts envía el MERGE a BigQuery. El DAG también se programa a las 03:00 UTC. Se validó una ejecución manual completa con ambas tareas en estado success.
Cómo reproducir la prueba
1. Preparar BigQuery
1. Crea los datasets SANDBOX_PRUEBA_TECNICA e INTEGRATION en la multirregión EU. El proyecto necesita facturación habilitada para ejecutar el MERGE.
2. Crea la tabla integration_prueba_tecnica en INTEGRATION con los campos id INT64 NOT NULL, user_id INT64, title STRING, body STRING y fecha_transformacion DATE NOT NULL. El script de carga crea la tabla posts con su esquema.
3. Configura tus propias credenciales de Google Cloud. Para ejecutar todo el pipeline con una cuenta de servicio, concédele BigQuery Job User en el proyecto y BigQuery Data Editor en los dos datasets.
4. Sustituye el ID del proyecto en sql/transform.sql y dags/pipeline_bigquery.py por el de tu proyecto. Mantén ese mismo valor en GOOGLE_CLOUD_PROJECT.
2. Ejecutar la carga y la transformación manualmente
Desde PowerShell, en la raíz del repositorio:
python -m pip install -r requirements.txt
$env:GOOGLE_CLOUD_PROJECT = "TU_ID_DE_PROYECTO"
$env:GOOGLE_APPLICATION_CREDENTIALS = "C:\ruta\a\tu-clave.json"
python load_posts.py
Después, ejecuta el contenido de sql/transform.sql en BigQuery. Para comprobar la idempotencia, repite el MERGE el mismo día UTC con los mismos datos y verifica que afecta 0 filas.
3. Ejecutar los DAGs
La prueba se realizó con Airflow 2.11.0 en Docker Desktop. Para revisar el DAG test, basta con cargar la carpeta dags en una instancia compatible. Para ejecutar ambos DAGs en Docker, desde la raíz del repositorio y con las variables del paso anterior configuradas:
$raiz = (Resolve-Path .).Path
$clave = (Resolve-Path $env:GOOGLE_APPLICATION_CREDENTIALS).Path
$opcionesDocker = @(
    "--rm", "--name", "airflow-pipeline",
    "-p", "127.0.0.1:8081:8080",
    "--mount", "type=bind,source=$raiz\dags,target=/opt/airflow/dags,readonly",
    "--mount", "type=bind,source=$raiz\api_client.py,target=/opt/airflow/pipeline/api_client.py,readonly",
    "--mount", "type=bind,source=$raiz\load_posts.py,target=/opt/airflow/pipeline/load_posts.py,readonly",
    "--mount", "type=bind,source=$raiz\sql,target=/opt/airflow/pipeline/sql,readonly",
    "--mount", "type=bind,source=$clave,target=/opt/airflow/credentials/pipeline-loader.json,readonly",
    "-e", "AIRFLOW__CORE__LOAD_EXAMPLES=False",
    "-e", "GOOGLE_CLOUD_PROJECT=$env:GOOGLE_CLOUD_PROJECT",
    "-e", "GOOGLE_APPLICATION_CREDENTIALS=/opt/airflow/credentials/pipeline-loader.json",
    "-e", "AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT=google-cloud-platform://"
)
docker run @opcionesDocker apache/airflow:2.11.0 standalone
Abre Airflow en el puerto 8081 e inicia sesión con las credenciales que aparecen en la terminal. Activa pipeline_bigquery, lanza una ejecución manual y verifica en Graph que ambas tareas terminan en verde. Para la ejecución programada, deja el DAG activo y el contenedor en marcha a las 03:00 UTC.

El archivo JSON de credenciales se usa únicamente en el entorno local y debe mantenerse fuera de Git.

## Evidencias de ejecución

Consulta la carpeta [Capturas_imagenes](Capturas_imagenes/) para ver las
capturas de las comprobaciones realizadas durante la prueba.

## Connection y hook
O sea:

 transformar_posts = BigQueryInsertJobOperator(
        task_id="transformar_posts",
        project_id="prueba-tecnica-pipeline-519316",
        location="EU",
        gcp_conn_id="google_cloud_default",
        configuration={
            "query": {
                "query": "{% include 'transform.sql' %}",
                "useLegacySql": False,
            },
        },
    )

Este es mi parte del codigo que representa la creacion de una de las 2 tareas del dag, en este caso llamada "transformar_post". Esta tarea es un operador que define como se lleva a cabo la tarea que es ejecutar el sql. Dentro de este operador, uno de sus componentes para llevarla a cabo es la connection "google_cloud_default" que indica que conexion usar y que luego sera usada dentro del hook para ejecutarla. Es decir el hook usa la definicion de conexion para poder realizar la tarea.
