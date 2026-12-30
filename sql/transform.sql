MERGE `prueba-tecnica-pipeline-519316.INTEGRATION.integration_prueba_tecnica` AS destino
USING (
  SELECT
    id,
    userId AS user_id,
    title,
    body,
    CURRENT_DATE('UTC') AS fecha_transformacion
  FROM `prueba-tecnica-pipeline-519316.SANDBOX_PRUEBA_TECNICA.posts`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY id
    ORDER BY userId, title, body
  ) = 1
) AS origen
ON destino.id = origen.id
  AND destino.fecha_transformacion = origen.fecha_transformacion

WHEN MATCHED AND (
  destino.user_id IS DISTINCT FROM origen.user_id
  OR destino.title IS DISTINCT FROM origen.title
  OR destino.body IS DISTINCT FROM origen.body
) THEN
  UPDATE SET
    user_id = origen.user_id,
    title = origen.title,
    body = origen.body

WHEN NOT MATCHED THEN
  INSERT (id, user_id, title, body, fecha_transformacion)
  VALUES (origen.id, origen.user_id, origen.title, origen.body, origen.fecha_transformacion);