"""
test_pipeline.py
Tests unitaires pour le pipeline e-commerce.
"""

import pytest
import csv
import os
import tempfile

# ─── FONCTIONS À TESTER (copiées du DAG pour isolation) ─────────────────────

def quality_check_logic(filepath):
    """Contrôle qualité : retourne (valid_rows, invalid_rows)"""
    valid_rows, invalid_rows = [], []
    with open(filepath, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                invoice_no = int(row["InvoiceNo"])
                quantity   = float(row["Quantity"])
                unit_price = float(row["UnitPrice"])
                montant    = float(row["Montant"])
                if invoice_no <= 0 or quantity <= 0 or unit_price < 0 or montant < 0:
                    row["error"] = "Valeur invalide"
                    invalid_rows.append(row)
                else:
                    valid_rows.append(row)
            except (ValueError, KeyError) as e:
                row["error"] = str(e)
                invalid_rows.append(row)
    return valid_rows, invalid_rows


def compute_kpis_logic(rows):
    """Calcule les KPIs à partir des lignes valides."""
    nb_commandes     = len(rows)
    nb_clients       = len(set(r["CustomerID"] for r in rows))
    chiffre_affaires = sum(float(r["Montant"]) for r in rows)
    panier_moyen     = round(chiffre_affaires / nb_commandes, 2) if nb_commandes else 0
    return {
        "nb_commandes"    : nb_commandes,
        "nb_clients"      : nb_clients,
        "chiffre_affaires": round(chiffre_affaires, 2),
        "panier_moyen"    : panier_moyen,
    }

# ─── FIXTURES ────────────────────────────────────────────────────────────────

@pytest.fixture
def valid_csv(tmp_path):
    """CSV valide pour les tests."""
    f = tmp_path / "test_valid.csv"
    f.write_text(
        "InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,Montant,CustomerID,Country\n"
        "536365,85123A,WHITE HEART HOLDER,6,2026-01-03,2.55,15.30,17850,United Kingdom\n"
        "536366,71053,WHITE METAL LANTERN,6,2026-01-03,3.39,20.34,17850,United Kingdom\n",
        encoding="utf-8"
    )
    return str(f)

@pytest.fixture
def mixed_csv(tmp_path):
    """CSV avec une ligne invalide."""
    f = tmp_path / "test_mixed.csv"
    f.write_text(
        "InvoiceNo,StockCode,Description,Quantity,InvoiceDate,UnitPrice,Montant,CustomerID,Country\n"
        "536365,85123A,VALID PRODUCT,6,2026-01-03,2.55,15.30,17850,United Kingdom\n"
        "-99999,INVALID,BAD PRODUCT,-5,2026-01-03,-1.00,-5.00,99999,Unknown\n",
        encoding="utf-8"
    )
    return str(f)

@pytest.fixture
def empty_csv(tmp_path):
    """CSV vide."""
    f = tmp_path / "test_empty.csv"
    f.write_text("", encoding="utf-8")
    return str(f)

# ─── TESTS ───────────────────────────────────────────────────────────────────

class TestQualityCheck:
    def test_valid_file_all_rows_valid(self, valid_csv):
        valid, invalid = quality_check_logic(valid_csv)
        assert len(valid) == 2
        assert len(invalid) == 0

    def test_mixed_file_rejects_invalid_rows(self, mixed_csv):
        valid, invalid = quality_check_logic(mixed_csv)
        assert len(valid) == 1
        assert len(invalid) == 1

    def test_invalid_row_has_error_field(self, mixed_csv):
        _, invalid = quality_check_logic(mixed_csv)
        assert "error" in invalid[0]

    def test_empty_file_returns_no_rows(self, empty_csv):
        valid, invalid = quality_check_logic(empty_csv)
        assert len(valid) == 0
        assert len(invalid) == 0


class TestKPIs:
    def test_nb_commandes(self, valid_csv):
        valid, _ = quality_check_logic(valid_csv)
        kpis = compute_kpis_logic(valid)
        assert kpis["nb_commandes"] == 2

    def test_chiffre_affaires(self, valid_csv):
        valid, _ = quality_check_logic(valid_csv)
        kpis = compute_kpis_logic(valid)
        assert kpis["chiffre_affaires"] == pytest.approx(35.64, 0.01)

    def test_panier_moyen(self, valid_csv):
        valid, _ = quality_check_logic(valid_csv)
        kpis = compute_kpis_logic(valid)
        assert kpis["panier_moyen"] == pytest.approx(17.82, 0.01)

    def test_nb_clients(self, valid_csv):
        valid, _ = quality_check_logic(valid_csv)
        kpis = compute_kpis_logic(valid)
        assert kpis["nb_clients"] == 1  # même CustomerID dans le fixture

    def test_empty_rows_returns_zero_kpis(self):
        kpis = compute_kpis_logic([])
        assert kpis["nb_commandes"] == 0
        assert kpis["chiffre_affaires"] == 0
        assert kpis["panier_moyen"] == 0


class TestFileChecks:
    def test_file_exists(self, valid_csv):
        assert os.path.exists(valid_csv)

    def test_file_not_empty(self, valid_csv):
        assert os.path.getsize(valid_csv) > 0

    def test_empty_file_is_empty(self, empty_csv):
        assert os.path.getsize(empty_csv) == 0
