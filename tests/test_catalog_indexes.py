"""Volet 1, MongoDB: the catalog queries use their indexes (explain), measured on 5 000 products."""
import pytest

from catalog.main import ensure_indexes

CATEGORIES = ["proteines", "creatine", "snacks", "accessoires", "vitamines"]


@pytest.fixture
def big_catalog(catalog_collection):
    docs = [{"product_id": i, "name": f"Produit {i} " + ("whey isolate vanille" if i % 50 == 0 else "standard"),
             "category": CATEGORIES[i % 5], "price_cents": 100 + i, "tags": [CATEGORIES[i % 5]],
             "description": "Article de demonstration", "attributes": {}, "status": "active"}
            for i in range(1, 5001)]
    catalog_collection.insert_many(docs)
    return catalog_collection


def winning(explain: dict) -> tuple[set[str], int]:
    stages, plan = set(), explain["queryPlanner"]["winningPlan"]
    plan = plan.get("queryPlan", plan)  # MongoDB 7 (slot-based engine) nests the classic plan

    def walk(node):
        stages.add(node.get("stage"))
        for child in [node.get("inputStage")] + node.get("inputStages", []):
            if child:
                walk(child)
    walk(plan)
    return stages, explain["executionStats"]["totalDocsExamined"]


QUERIES = {
    "product by id": {"product_id": 4242},
    "category": {"category": "proteines"},
    "text search": {"$text": {"$search": "whey"}},
}


@pytest.mark.parametrize("name", QUERIES)
def test_query_uses_an_index(big_catalog, name):
    before = big_catalog.find(QUERIES[name] if name != "text search" else {"name": {"$regex": "whey"}}) \
        .explain()
    ensure_indexes(big_catalog)
    after = big_catalog.find(QUERIES[name]).explain()
    stages_before, examined_before = winning(before)
    stages_after, examined_after = winning(after)
    print(f"{name}: avant {stages_before} {examined_before} docs lus -> apres {stages_after} {examined_after} docs lus")
    assert "COLLSCAN" in stages_before and examined_before == 5000
    assert "COLLSCAN" not in stages_after
    assert stages_after & {"IXSCAN", "TEXT_MATCH", "TEXT_OR", "TEXT"}
    assert examined_after < examined_before / 4
