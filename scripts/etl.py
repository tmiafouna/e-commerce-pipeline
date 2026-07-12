from pymongo import MongoClient
from datetime import datetime
import random

# ─── 1. CONNEXION MONGODB ───────────────────────────────────────────────────
client = MongoClient("mongodb://admin:admin123@localhost:27018/")
db = client["ecommerce"]
collection = db["orders"]

# ─── 2. EXTRACTION (données simulées e-commerce) ────────────────────────────
def extract():
    produits = ["Laptop", "Phone", "Tablet", "Headphones", "Camera"]
    clients  = ["Alice", "Bob", "Charlie", "Diana", "Eve"]

    commandes = []
    for i in range(1, 11):
        commande = {
            "order_id"  : i,
            "client"    : random.choice(clients),
            "produit"   : random.choice(produits),
            "quantite"  : random.randint(1, 5),
            "prix"      : round(random.uniform(50, 1500), 2),
            "date"      : datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "statut"    : random.choice(["en attente", "expédié", "livré"])
        }
        commandes.append(commande)
    return commandes

# ─── 3. TRANSFORMATION ──────────────────────────────────────────────────────
def transform(commandes):
    for c in commandes:
        c["total"] = round(c["prix"] * c["quantite"], 2)
        c["statut"] = c["statut"].upper()
    return commandes

# ─── 4. CHARGEMENT DANS MONGODB ─────────────────────────────────────────────
def load(commandes):
    collection.delete_many({})          # reset avant chaque run
    result = collection.insert_many(commandes)
    print(f"✅ {len(result.inserted_ids)} commandes insérées dans MongoDB")

# ─── 5. PIPELINE COMPLET ────────────────────────────────────────────────────
def run_pipeline():
    print("🚀 Démarrage du pipeline ETL...")
    raw       = extract()
    processed = transform(raw)
    load(processed)
    print("✅ Pipeline terminé.")

if __name__ == "__main__":
    run_pipeline()
