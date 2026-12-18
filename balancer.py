
import threading
import time

import requests
from flask import Flask, jsonify, request, Response

app = Flask(__name__)

# Пул экземпляров сервиса в Docker
instances = [
    {"host": "app1", "port": 5001, "available": False},
    {"host": "app2", "port": 5001, "available": False},
    {"host": "app3", "port": 5001, "available": False}
]

# Синхронизация доступа к пулу и Round Robin
pool_lock = threading.Lock()
next_index = 0


def health_checker():
    """Проверка доступности экземпляров каждые 5 секунд."""
    while True:
        with pool_lock:
            current_instances = list(instances)

        for instance in current_instances:
            url = (
                f"http://{instance['host']}:"
                f"{instance['port']}/health"
            )

            try:
                response = requests.get(url, timeout=1)
                available = response.status_code == 200
            except requests.RequestException:
                available = False

            with pool_lock:
                for item in instances:
                    if (
                        item["host"] == instance["host"]
                        and item["port"] == instance["port"]
                    ):
                        item["available"] = available
                        break

        time.sleep(5)


def get_next_instance():
    """Выбор следующего доступного экземпляра Round Robin."""
    global next_index

    with pool_lock:
        active = [
            item.copy()
            for item in instances
            if item["available"]
        ]

        if not active:
            return None

        instance = active[next_index % len(active)]
        next_index = (next_index + 1) % len(active)

        return instance


@app.route("/instances", methods=["GET"])
def get_instances():
    """Возвращает список экземпляров и их состояние."""
    with pool_lock:
        return jsonify(instances)


@app.route("/instances", methods=["POST"])
def add_instance():
    """Добавляет новый экземпляр в пул."""
    data = request.get_json(silent=True) or {}

    host = data.get("host")
    port = data.get("port")

    if (
        not host
        or not isinstance(port, int)
        or isinstance(port, bool)
        or not 1 <= port <= 65535
    ):
        return jsonify({"error": "Invalid host or port"}), 400

    with pool_lock:
        for item in instances:
            if item["host"] == host and item["port"] == port:
                return jsonify({"error": "Instance already exists"}), 409

        instances.append({
            "host": host,
            "port": port,
            "available": False
        })

    return jsonify({"message": "Instance added"}), 201


@app.route("/instances/<host>:<int:port>", methods=["DELETE"])
def delete_instance(host, port):
    """Удаляет экземпляр из пула."""
    with pool_lock:
        for item in instances:
            if item["host"] == host and item["port"] == port:
                instances.remove(item)
                return jsonify({"message": "Instance deleted"})

    return jsonify({"error": "Instance not found"}), 404


def proxy_request(path=""):
    """Перенаправляет запрос на выбранный экземпляр."""
    instance = get_next_instance()

    if instance is None:
        return jsonify({"error": "No available instances"}), 503

    url = (
        f"http://{instance['host']}:"
        f"{instance['port']}/{path}"
    )

    if request.query_string:
        url += "?" + request.query_string.decode()

    headers = {
        key: value
        for key, value in request.headers
        if key.lower() not in (
            "host",
            "content-length",
            "connection",
            "transfer-encoding",
            "accept-encoding"
        )
    }

    try:
        response = requests.request(
            method=request.method,
            url=url,
            headers=headers,
            data=request.get_data(),
            timeout=10
        )

        excluded_headers = {
            "content-encoding",
            "content-length",
            "transfer-encoding",
            "connection"
        }

        response_headers = [
            (key, value)
            for key, value in response.headers.items()
            if key.lower() not in excluded_headers
        ]

        return Response(
            response.content,
            status=response.status_code,
            headers=response_headers
        )

    except requests.RequestException as error:
        return jsonify({"error": str(error)}), 502


@app.route("/", defaults={"path": ""}, methods=[
    "GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"
])
@app.route("/<path:path>", methods=[
    "GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"
])
def proxy(path):
    if path == "instances":
        return jsonify({"error": "Method not allowed"}), 405

    return proxy_request(path)


if __name__ == "__main__":
    checker = threading.Thread(
        target=health_checker,
        daemon=True
    )
    checker.start()

    app.run(
        host="0.0.0.0",
        port=8000,
        debug=False,
        use_reloader=False
    )
