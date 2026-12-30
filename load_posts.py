import os

from google.cloud import bigquery

from api_client import PostsApiClient


class BigQueryLoader:
    def __init__(self, project_id: str):
        self.client = bigquery.Client(project=project_id)

    def load_posts(self, posts: list[dict], table_id: str) -> int:
        if not posts:
            raise ValueError("La API no devolvió registros para cargar.")

        job_config = bigquery.LoadJobConfig(
            schema=[
                bigquery.SchemaField("id", "INTEGER", mode="REQUIRED"),
                bigquery.SchemaField("userId", "INTEGER"),
                bigquery.SchemaField("title", "STRING"),
                bigquery.SchemaField("body", "STRING"),
            ],
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )

        job = self.client.load_table_from_json(
            posts, table_id, job_config=job_config
        )
        job.result()
        return job.output_rows


if __name__ == "__main__":
    project_id = os.environ["GOOGLE_CLOUD_PROJECT"]
    table_id = f"{project_id}.SANDBOX_JSONPLACEHOLDER.posts"

    posts = PostsApiClient().download_posts()
    rows_loaded = BigQueryLoader(project_id).load_posts(posts, table_id)
    print(f"Registros cargados: {rows_loaded} en {table_id}")