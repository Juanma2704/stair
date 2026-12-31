"""Upload, list, download and delete a file. Needs the server's `files` feature.

    python examples/files.py
"""

from stair_sdk import Client


def main() -> None:
    with Client.connect() as client:
        info = client.files.upload("examples/hello.txt", b"hello stair", content_type="text/plain")
        print(f"uploaded {info.path} version {info.version}, {info.size} bytes")

        page = client.files.list("examples/")
        for entry in page.files:
            print(entry.path, entry.size, entry.content_type)

        print(client.files.download("examples/hello.txt").decode())
        client.files.delete("examples/hello.txt")


if __name__ == "__main__":
    main()
