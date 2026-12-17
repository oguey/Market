"""Demo driver for the jury: every call goes through the API gateway, like the front.

    python scripts/demo.py seed            # 6 supplements (different attributes) + stock in both warehouses
    python scripts/demo.py orders 5        # 5 paid orders            -> Overview: orders, revenue, chart
    python scripts/demo.py fail 3          # 3 refused payments (>200 EUR) -> saga releases stock + stream alert
    python scripts/demo.py spike 12        # 12 orders in a row       -> "pic de commandes" alert
    python scripts/demo.py saturate        # Lyon-Est filled to 93 %  -> Logistics: "saturation proche" + alert
    python scripts/demo.py lowstock        # one product down to 2 units -> low stock alert
    python scripts/demo.py rbac            # 401 without token, 403 with the wrong role, 201 with the right one
    python scripts/demo.py summary         # what the Overview tab shows (GET /v1/dashboard/summary)
    python scripts/demo.py idempotence    # same request twice with the same Idempotency-Key -> only one order created
    
Passwords are read from .env (SEED_*_PASSWORD), never typed in the repository. Standard library only.
"""
import json
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

BASE = "http://localhost:3000"
ROOT = Path(__file__).resolve().parent.parent
USERS = {"admin": ("admin@market.test", "SEED_ADMIN_PASSWORD"),
         "analyst": ("lea@market.test", "SEED_ANALYST_PASSWORD"),
         "logistics": ("karim@market.test", "SEED_LOGISTICS_PASSWORD"),
         "catalog_manager": ("catalog@market.test", "SEED_CATALOG_PASSWORD")}

# FitMarket sells sports nutrition: each category has its own characteristics, which is why the catalog is in MongoDB.
PRODUCTS = [
    (1, "Whey Isolate Vanille 2 kg", "Protéines", 7490,
     {"flavor": "vanille", "weight_g": 2000, "protein_per_serving_g": 27, "servings": 66}),
    (2, "Créatine Monohydrate 500 g", "Créatine", 2990,
     {"form": "poudre", "weight_g": 500, "purity": "Creapure", "servings": 166}),
    (3, "Barres protéinées Choco-Noisette x12", "Snacks", 2490,
     {"flavor": "chocolat-noisette", "units": 12, "protein_per_bar_g": 20, "sugar_per_bar_g": 1.8}),
    (4, "Shaker FitMarket 700 ml", "Accessoires", 990,
     {"capacity_ml": 700, "material": "Tritan sans BPA", "dishwasher_safe": True}),
    (5, "Pré-workout Citron Yuzu 300 g", "Pré-workout", 3490,
     {"flavor": "citron-yuzu", "weight_g": 300, "caffeine_mg_per_serving": 200, "servings": 30}),
    (6, "Multivitamines Sport", "Vitamines", 1990,
     {"capsules": 90, "dosage": "2 gélules / jour", "vegan": True}),
]


def env(name: str) -> str:
    for line in (ROOT / ".env").read_text().splitlines():
        if line.startswith(name + "="):
            return line.split("=", 1)[1].strip()
    sys.exit(f"{name} missing from .env")


def call(method: str, path: str, body=None, token: str | None = None, headers=None) -> tuple[int, dict | list | None]:
    req = urllib.request.Request(BASE + path, method=method, data=json.dumps(body).encode() if body is not None else None)
    req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as err:
        raw = err.read()
        try:
            return err.code, json.loads(raw)
        except ValueError:
            return err.code, {"detail": raw.decode(errors="replace")}


def login(role: str = "admin") -> str:
    email, var = USERS[role]
    status, body = call("POST", "/api/auth/login", {"email": email, "password": env(var)})
    if status != 200:
        sys.exit(f"login {email}: {status} {body}")
    return body["access_token"]


def gql(token: str, query: str, variables=None):
    return call("POST", "/api/catalog/graphql", {"query": query, "variables": variables or {}}, token)


def set_stock(token, product_id, warehouse_id, quantity):
    status, body = call("PUT", f"/api/inventory/inventory/{product_id}",
                        {"warehouse_id": warehouse_id, "quantity": quantity}, token)
    print(f"  stock produit {product_id} entrepot {warehouse_id} = {quantity} -> {status}")
    return body


def order(token, product_id, quantity, customer_id=1):
    status, body = call("POST", "/api/orders/orders",
                        {"customer_id": customer_id, "items": [{"product_id": product_id, "quantity": quantity}]},
                        token, {"Idempotency-Key": f"demo-{uuid.uuid4()}"})
    shown = body.get("status") if isinstance(body, dict) and "status" in body else body
    print(f"  commande {product_id} x{quantity} -> {status} {shown}")
    return status, body


def seed():
    t = login()
    for pid, name, category, price, attrs in PRODUCTS:
        status, body = gql(t, "mutation($in: ProductInput!) { createProduct(input: $in) { productId } }",
                           {"in": {"productId": pid, "name": name, "category": category, "priceCents": price,
                                   "attributes": attrs, "tags": [category]}})
        errors = (body or {}).get("errors")
        if errors and "already exists" in errors[0].get("message", ""):
            # upsert: an older seed left this id, bring it up to date instead of skipping it
            status, body = gql(t, "mutation($id: Int!, $p: ProductPatch!) { updateProduct(productId: $id, patch: $p) { productId } }",
                               {"id": pid, "p": {"name": name, "category": category, "priceCents": price,
                                                 "attributes": attrs, "tags": [category]}})
            errors = (body or {}).get("errors")
            print(f"  produit {pid} {name}: {errors[0]['message'] if errors else 'mis a jour'}")
        else:
            print(f"  produit {pid} {name}: {errors[0]['message'] if errors else 'cree'}")
    for pid, wh, qty in [(1, 1, 120), (2, 1, 80), (3, 1, 200), (5, 1, 60), (6, 1, 90), (1, 2, 40), (4, 2, 300)]:
        set_stock(t, pid, wh, qty)



def idempotence():
    """Meme requete, meme Idempotency-Key, envoyee deux fois : une seule commande est creee."""
    t = login()
    body = {"customer_id": 1, "items": [{"product_id": 3, "quantity": 1}]}
    headers = {"Idempotency-Key": f"demo-{uuid.uuid4()}"}
    for essai in (1, 2):
        status, resp = call("POST", "/api/orders/orders", body, t, headers)
        ident = resp.get("id") if isinstance(resp, dict) else None
        print(f"  envoi {essai} -> {status} commande {ident}")
    print("  attendu : 201 puis 200, avec le meme numero de commande")


def main(argv):
    cmd, n = (argv + ["help"])[0], int(argv[1]) if len(argv) > 1 else None
    if cmd == "seed":
        seed()
    elif cmd == "orders":
        t = login()
        for i in range(n or 5):
            order(t, PRODUCTS[i % 3][0], 1 + i % 2)
    elif cmd == "fail":
        t = login()
        for _ in range(n or 3):
            order(t, 1, 3)  # 3 x 74.90 EUR (whey 2 kg) = 224.70 EUR > 200 EUR -> payment refused, stock released
    elif cmd == "spike":
        t = login()
        # Spark counts orders per 1-minute window: start early in a minute so all orders land in the same one.
        second = time.localtime().tm_sec
        if second > 45:
            print(f"  (attente de {60 - second} s pour rester dans une seule fenetre d'1 minute)")
            time.sleep(60 - second + 1)
        for _ in range(n or 12):
            order(t, 6, 1)  # multivitamines: 90 in stock, untouched by the other scenarios
    elif cmd == "saturate":
        set_stock(login("logistics"), 4, 2, 4600)  # Lyon-Est: 4600 shakers + 40 whey = 4640 / 5000 = 93 %
    elif cmd == "lowstock":
        set_stock(login("logistics"), 3, 1, 2)
    elif cmd == "rbac":
        body = {"customer_id": 1, "items": [{"product_id": 3, "quantity": 1}]}
        print("  sans jeton             ->", call("POST", "/api/orders/orders", body)[0])
        print("  jeton invalide         ->", call("POST", "/api/orders/orders", body, "abc.def.ghi")[0])
        print("  analyst (lecture seule)->", call("POST", "/api/orders/orders", body, login("analyst"))[0])
        print("  admin                  ->", order(login(), 3, 1)[0])
    elif cmd == "summary":
        status, body = call("GET", "/api/dashboard/dashboard/summary", token=login("analyst"))
        print(json.dumps(body, indent=2, ensure_ascii=False))

    elif cmd == "idempotence":
        idempotence()
    else:
        print(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
