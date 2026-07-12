"""
check_mongodb.py
Vérifie que les données ont bien été stockées dans MongoDB.
"""

from pymongo import MongoClient
from datetime import datetime

def check_mongodb():
    try:
        client = MongoClient("mongodb://admin:admin123@localhost:27018/", serverSelectionTimeoutMS=5000)
        client.server_info()  # Force la connexion

        db  = client["ecommerce_analytics"]
        col = db["sales_metrics"]

        count = col.count_documents({})
        print(f"✅ Connexion MongoDB OK")
        print(f"   Base     : ecommerce_analytics")
        print(f"   Collection: sales_metrics")
        print(f"   Documents : {count}")

        if count > 0:
            last = col.find_one(sort=[("_id", -1)])
            print(f"\n   Dernier document :")
            print(f"   - Date       : {last.get('execution_date')}")
            print(f"   - Statut     : {last.get('status')}")
            print(f"   - Commandes  : {last.get('global_metrics', {}).get('nb_commandes')}")
            print(f"   - CA         : {last.get('global_metrics', {}).get('chiffre_affaires')} €")

        client.close()
        return True

    except Exception as e:
        print(f"❌ Erreur MongoDB : {e}")
        return False

if __name__ == "__main__":
    check_mongodb()
