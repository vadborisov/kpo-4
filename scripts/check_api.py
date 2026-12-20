"""Проверка ВышМаркета через HTTP. Запуск: python3 scripts/check_api.py."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def run(base_url):
    def request(method, path, status, user=None, body=None):
        headers = {}
        if user is not None:
            headers["X-User-ID"] = user
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode()
        query = Request(base_url + path, data=data, headers=headers, method=method)
        try:
            with urlopen(query, timeout=10) as response:
                code, payload = response.status, response.read()
        except HTTPError as error:
            code, payload = error.code, error.read()
        except URLError as error:
            raise RuntimeError(f"{method} {path}: {error.reason}") from error
        check(code == status, f"{method} {path}: ожидался HTTP {status}, получен {code} {payload!r}")
        return json.loads(payload) if payload else None

    def open_account(user, amount):
        account = request("POST", "/accounts", 201, user)
        check(account == {"user_id": user, "balance": 0}, f"Новый счёт: {account}")
        request("POST", "/accounts/top-up", 200, user, {"amount": amount})

    def create_order(user, amount):
        order = request("POST", "/orders", 202, user, {"amount": amount, "description": "Проверка API"})
        check(order["status"] == "NEW", f"Ответ на создание заказа: {order}")
        check(order["user_id"] == user and order["amount"] == amount, f"Новый заказ: {order}")
        return order["id"]

    def wait_orders(user, order_ids):
        expected_ids = set(order_ids)
        deadline = monotonic() + 30
        while monotonic() < deadline:
            response = request("GET", "/orders", 200, user)
            orders = {order["id"]: order for order in response}
            if expected_ids.issubset(orders) and all(orders[key]["status"] != "NEW" for key in expected_ids):
                return [orders[key] for key in order_ids]
            sleep(0.25)
        raise AssertionError(f"Заказы пользователя {user} не завершились за 30 секунд")

    def balance(user):
        return request("GET", "/accounts/balance", 200, user)["balance"]

    suffix = uuid4().hex
    user = f"smoke-{suffix}"
    other = f"other-{suffix}"
    request("GET", "/health", 200)
    request("GET", "/orders", 400)
    request("GET", "/orders", 400, "bad!user")
    request("GET", "/accounts/balance", 404, user)
    open_account(user, 10000)
    request("POST", "/accounts", 409, user)
    request("POST", "/accounts/top-up", 400, user, {"amount": 0})
    request("POST", "/accounts/top-up", 400, user, {"amount": 1.5})
    request("POST", "/accounts/top-up", 409, user, {"amount": 1_000_000_000_000})
    request("POST", "/orders", 400, user, {"amount": -1})
    check(balance(user) == 10000, "Отклонённые операции должны сохранять баланс")
    paid_id = create_order(user, 3500)
    paid, = wait_orders(user, [paid_id])
    check(paid["status"] == "FINISHED", f"Заказ на 3500: {paid}")
    paid_details = request("GET", f"/orders/{paid_id}", 200, user)
    check(paid_details == paid, f"Ответ на запрос отдельного заказа: {paid_details}")
    request("GET", f"/orders/{paid_id}", 404, other)

    failed_id = create_order(user, 7000)
    failed, = wait_orders(user, [failed_id])
    check(
        failed["status"] == "CANCELLED" and failed["failure_reason"] == "insufficient_funds",
        f"Заказ с недостаточным балансом: {failed}",
    )
    check(balance(user) == 6500, "После одного списания баланс должен быть 6500")

    no_account_id = create_order(other, 100)
    no_account, = wait_orders(other, [no_account_id])
    check(
        no_account["status"] == "CANCELLED" and no_account["failure_reason"] == "account_not_found",
        f"Заказ пользователя без счёта: {no_account}",
    )
    check(
        {order["id"] for order in request("GET", "/orders", 200, other)} == {no_account_id},
        "Список должен содержать только заказы владельца",
    )
    print("Счёт, оплата, два отказа и доступ к заказам: OK")

    limited = f"limited-{suffix}"
    open_account(limited, 500)
    with ThreadPoolExecutor(max_workers=10) as executor:
        ids = list(executor.map(lambda _: create_order(limited, 100), range(10)))
    orders = wait_orders(limited, ids)
    check(sum(order["status"] == "FINISHED" for order in orders) == 5, "Должно пройти ровно 5 оплат")
    check(
        sum(order.get("failure_reason") == "insufficient_funds" for order in orders) == 5,
        "Должно быть ровно 5 отказов по балансу",
    )
    check(balance(limited) == 0, "После пяти оплат баланс должен быть нулевым")
    print("Параллельные списания с ограниченным балансом: OK")

    mixed = f"mixed-{suffix}"
    open_account(mixed, 1200)
    with ThreadPoolExecutor(max_workers=20) as executor:
        order_futures = []
        top_up_futures = []
        for index in range(20):
            top_up_futures.append(
                executor.submit(request, "POST", "/accounts/top-up", 200, mixed, {"amount": 50})
            )
            if index < 15:
                order_futures.append(executor.submit(create_order, mixed, 80))
        ids = [future.result() for future in order_futures]
        for future in top_up_futures:
            future.result()
    orders = wait_orders(mixed, ids)
    check(all(order["status"] == "FINISHED" for order in orders), "Все 15 заказов должны оплатиться")
    check(balance(mixed) == 1000, "Баланс должен быть 1200 + 20×50 − 15×80 = 1000")
    print("Параллельные пополнения и списания: OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://localhost:8080")
    args = parser.parse_args()
    run(args.base_url.rstrip("/"))
