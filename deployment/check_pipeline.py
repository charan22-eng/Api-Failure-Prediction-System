"""Run on an isolated Compose project after starting python-ml, Kafka and MongoDB."""
import json
import subprocess
import time
from urllib.error import URLError
from urllib.request import Request, urlopen


def read(url, body=None):
    request = Request(url, data=json.dumps(body).encode() if body else None,
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=5) as response:
        return json.load(response)


def wait_for(name, predicate, seconds=120):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if predicate():
                print(f"Verified {name}", flush=True)
                return
        except (URLError, TimeoutError, ConnectionError):
            pass
        time.sleep(2)
    raise RuntimeError(f"Timed out waiting for {name}")


def main():
    base = "http://127.0.0.1:8000"
    wait_for("FastAPI", lambda: read(base + "/health"))
    if read(base + "/targets"):
        raise RuntimeError("Use a fresh CI database. Existing targets found.")
    for name, path in (("healthy", "/health"), ("missing", "/missing")):
        result = read(base + "/targets", {"name": name, "url": "http://python-ml:8000" + path})
        assert result["status"] == "success", result
    # Insert local targets before starting Spring so the demo seeder stays inactive.
    subprocess.run(["docker", "compose", "up", "-d", "--no-build", "springboot"], check=True)
    wait_for("partition assignment", lambda: read(base + "/health")["status"] == "up")

    def logged():
        rows = read(base + "/logs")
        return (any(x["api"] == "healthy" and x["status"] == 200 for x in rows)
                and any(x["api"] == "missing" and x["status"] == 404
                        and x["anomaly"] == -1 and x["reason"] == "http" for x in rows))

    wait_for("HTTP 200 and 404 through Kafka, Python and MongoDB", logged)
    url = "http://127.0.0.1:9090/api/v1/query?query=monitor_measurements_total"
    wait_for("Prometheus scrape", lambda: any(
        item["metric"]["reason"] == "http" and float(item["value"][1]) > 0
        for item in read(url)["data"]["result"]))
    wait_for("Grafana", lambda: read("http://127.0.0.1:3001/api/health")["database"] == "ok")


if __name__ == "__main__":
    main()
