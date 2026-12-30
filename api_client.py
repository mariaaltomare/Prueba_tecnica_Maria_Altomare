import requests


class PostsApiClient:
    URL = "https://jsonplaceholder.typicode.com/posts"

    def download_posts(self) -> list[dict]:
        response = requests.get(self.URL, timeout=30)
        response.raise_for_status()
        return response.json()


if __name__ == "__main__":
    posts = PostsApiClient().download_posts()
    print(f"Registros descargados: {len(posts)}")
    if posts:
        print(f"Primer registro: {posts[0]}")