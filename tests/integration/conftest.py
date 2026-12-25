"""Real servers in containers. Without Docker the tests are skipped locally and fail in CI."""

import json
import os
import re
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import docker
import pytest
from docker.errors import DockerException
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer, Reaper
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

BUCKET = "landing"
ACCESS, SECRET = "ingestlane-test", "ingestlane-test-secret"


@pytest.fixture(scope="session", autouse=True)
def _docker() -> None:
    try:
        docker.from_env().ping()
    except DockerException:
        if os.environ.get("CI"):
            raise
        pytest.skip("Docker is not running")


@pytest.fixture(scope="session")
def _servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[PostgresContainer, DockerContainer]]:
    """Start both at the same time; most of the wait is the containers coming up."""
    config: Path = tmp_path_factory.mktemp("s3") / "s3.json"
    actions = ["Admin", "Read", "Write", "List", "Tagging"]
    credentials = [{"accessKey": ACCESS, "secretKey": SECRET}]
    config.write_text(json.dumps({"identities": [{"name": "t", "credentials": credentials, "actions": actions}]}))
    # The data is thrown away, so it stays in memory and is never flushed to disk.
    database = (
        PostgresContainer("postgres:18-alpine", driver="psycopg")
        .with_env("POSTGRES_INITDB_ARGS", "--no-sync")
        .with_command("postgres -c fsync=off -c full_page_writes=off")
        .with_tmpfs_mount("/var/lib/postgresql", "size=256m")
    )
    storage = (
        DockerContainer("chrislusf/seaweedfs:4.59")
        .with_command("server -s3 -s3.config=/etc/s3.json -dir=/data -volume.max=20 -master.volumeSizeLimitMB=64")
        .with_volume_mapping(str(config), "/etc/s3.json", "ro")
        .with_exposed_ports(8333)
        .waiting_for(LogMessageWaitStrategy("Start Seaweed S3 API Server"))
    )
    Reaper.get_instance()  # the shared clean-up container; two threads must not both create it
    with ThreadPoolExecutor(2) as pool:
        started = [pool.submit(container.start) for container in (database, storage)]
    try:
        for start in started:
            start.result()
        yield database, storage
    finally:
        with ThreadPoolExecutor(2) as pool:
            for container in (database, storage):
                pool.submit(container.stop)


@pytest.fixture(scope="session")
def postgres(_servers: tuple[PostgresContainer, DockerContainer]) -> str:
    url: str = _servers[0].get_connection_url()
    return url


@pytest.fixture(scope="session")
def _s3_server(_servers: tuple[PostgresContainer, DockerContainer]) -> str:
    container = _servers[1]
    url = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(8333)}"
    _wait_until_it_answers(url)
    return url


def _wait_until_it_answers(url: str) -> None:
    deadline = time.monotonic() + 60
    while True:
        try:
            urllib.request.urlopen(url, timeout=2)
            return
        except urllib.error.HTTPError:
            return  # it refuses anonymous access, so it is up
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


@pytest.fixture
def s3(_s3_server: str, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> str:
    """A URL prefix of its own for each test. The connector finds the server through the usual AWS variables."""
    import s3fs

    monkeypatch.setenv("AWS_ENDPOINT_URL", _s3_server)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", ACCESS)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", SECRET)
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    s3fs.S3FileSystem.clear_instance_cache()
    filesystem = s3fs.S3FileSystem()
    deadline = time.monotonic() + 60
    while not filesystem.exists(BUCKET):
        try:
            filesystem.mkdir(BUCKET)
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)
    return f"s3://{BUCKET}/{re.sub(r'[^a-z0-9_]+', '-', request.node.name)}"  # [ and ] would be a glob pattern
