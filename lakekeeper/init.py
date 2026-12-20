"""Set up the catalog as the pipeline's service account. Safe to rerun.

1. Bootstrap Lakekeeper: the pipeline (Keycloak client `spark`) becomes its admin.
2. Create the `bench` warehouse with STS on (Lakekeeper vends per-table credentials).
3. Make the developers known to the catalog and create the namespaces:
     tpch        TPC-H tables, loaded by the pipeline
     tpch_write  the pipeline's write tests
     peter_ws    peter's own namespace
4. Grants: peter may read tpch and write peter_ws; anna may only see the warehouse.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

LK = os.environ.get("LAKEKEEPER_URL", "http://lakekeeper:8181")
TOKEN_URL = os.environ["KEYCLOAK_TOKEN_URL"]
WAREHOUSE = "bench"


def token(user=None):
    form = {"client_id": os.environ["PIPELINE_CLIENT_ID"], "client_secret": os.environ["PIPELINE_CLIENT_SECRET"],
            "scope": "lakekeeper"}
    if user:
        form.update(grant_type="password", username=user, password=os.environ["USER_PASSWORD"])
    else:
        form["grant_type"] = "client_credentials"
    req = urllib.request.Request(TOKEN_URL, data=urllib.parse.urlencode(form).encode(), method="POST")
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read())["access_token"]


def call(method, path, tok, body=None, ok=(200, 201, 204)):
    req = urllib.request.Request(LK + path, data=json.dumps(body).encode() if body is not None else None, method=method)
    req.add_header("Authorization", f"Bearer {tok}")
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            raw = r.read()
            return r.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read()
        if e.code in ok:
            return e.code, {}
        try:
            return e.code, json.loads(raw)
        except json.JSONDecodeError:
            return e.code, {"raw": raw.decode(errors="replace")}


def must(status, body, what, ok=(200, 201, 204)):
    if status not in ok:
        sys.exit(f"{what}: {status} {body}")
    return body


def main():
    for _ in range(30):  # Keycloak may still be importing the realm
        try:
            admin = token()
            break
        except Exception:
            time.sleep(2)
    else:
        sys.exit("no token from Keycloak")

    info = must(*call("GET", "/management/v1/info", admin), "info")
    if not info.get("bootstrapped"):
        must(*call("POST", "/management/v1/bootstrap", admin, {"accept-terms-of-use": True}), "bootstrap")
        print("bootstrapped: the pipeline is the catalog admin")

    warehouses = must(*call("GET", "/management/v1/warehouse", admin), "list warehouses")["warehouses"]
    wh = next((w for w in warehouses if w["name"] == WAREHOUSE), None)
    if not wh:
        spec = json.load(open("/lakekeeper/warehouse.json"))
        wh = must(*call("POST", "/management/v1/warehouse", admin, spec), "create warehouse")
        print("warehouse created")
    wh_id = wh.get("warehouse-id") or wh.get("id")

    users = {}
    for name in ("peter", "anna"):
        t = token(name)
        call("GET", f"/catalog/v1/config?warehouse={WAREHOUSE}", t)  # first touch provisions the user
        me = must(*call("GET", "/management/v1/whoami", t), f"whoami {name}")
        users[name] = me.get("user", me)["id"]
    print("users:", users)

    for ns in ("tpch", "tpch_write", "peter_ws"):
        call("POST", f"/catalog/v1/{wh_id}/namespaces", admin, {"namespace": [ns]}, ok=(200, 201, 204, 409))
    ns_ids = {ns: must(*call("GET", f"/catalog/v1/{wh_id}/namespaces/{ns}", admin), ns)["properties"]["namespace_id"]
              for ns in ("tpch", "tpch_write", "peter_ws")}

    grants = [
        ("warehouse", wh_id, "describe"),
        ("namespace", ns_ids["tpch"], "select"),
        ("namespace", ns_ids["peter_ws"], "select"),
        ("namespace", ns_ids["peter_ws"], "create"),
        ("namespace", ns_ids["peter_ws"], "modify"),
    ]
    # anna can see the warehouse (so a denial is about the tables) but nothing in it
    grants = [("peter", *g) for g in grants] + [("anna", "warehouse", wh_id, "describe")]
    for user, kind, obj, relation in grants:
        must(*call("POST", f"/management/v1/permissions/{kind}/{obj}/assignments", admin,
                   {"writes": [{"type": relation, "user": users[user]}]}),
             f"grant {user} {relation} on {kind}", ok=(200, 201, 204, 409))  # 409: already granted
    print("grants: peter reads tpch and writes peter_ws; anna only sees the warehouse")


if __name__ == "__main__":
    main()
