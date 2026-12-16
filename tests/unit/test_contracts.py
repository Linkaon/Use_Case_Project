"""Contract-first : chaque route du contrat OpenAPI existe dans le code, et inversement."""
import importlib
from pathlib import Path

import pytest
import yaml
from graphql import build_schema

ROOT = Path(__file__).resolve().parents[2] / "services"
SERVICES = ["auth_svc", "orders_svc", "inventory_svc", "payments_svc", "dashboard_svc", "shop_svc"]
METHODS = {"get", "post", "put", "patch", "delete"}


@pytest.mark.parametrize("service", SERVICES)
def test_contrat_openapi_respecte(service):
    contract = yaml.safe_load((ROOT / service / "openapi.yaml").read_text(encoding="utf-8"))
    declared = {(m.upper(), p) for p, ops in contract["paths"].items() for m in ops if m in METHODS}
    app = importlib.import_module(f"{service}.main").app
    implemented = {(m, r.path) for r in app.routes for m in getattr(r, "methods", set())
                   if r.path.startswith("/v1/") and getattr(r, "include_in_schema", True) and m != "HEAD"}
    assert declared == implemented
    assert all(p.startswith("/v1/") for _, p in declared), "API versionnée"
    assert contract["components"]["securitySchemes"], "sécurité déclarée dans le contrat"


def test_contrat_graphql_chaque_champ_racine_est_protege():
    schema_sdl = (ROOT / "catalog_svc" / "schema.graphql").read_text(encoding="utf-8")
    build_schema(schema_sdl)  # le contrat est valide
    schema = importlib.import_module("catalog_svc.main").schema
    for type_name in ("Query", "Mutation"):
        for name, field in schema.type_map[type_name].fields.items():
            directives = [d.name.value for d in field.ast_node.directives]
            assert "auth" in directives, f"{type_name}.{name} sans @auth"


async def test_graphql_sans_jeton_unauthenticated_et_mauvais_role_forbidden():
    from ariadne import graphql
    from catalog_svc.main import schema
    from market_common.auth import Principal

    ok, result = await graphql(schema, {"query": "{ categories }"},
                               context_value={"principal": None, "auth_error": "Authentification requise"})
    assert result["errors"][0]["extensions"]["code"] == "UNAUTHENTICATED"
    ok, result = await graphql(schema, {"query": "mutation { archiveProduct(productId: 1) { productId } }"},
                               context_value={"principal": Principal("7", ["analyst"]), "auth_error": None})
    assert result["errors"][0]["extensions"]["code"] == "FORBIDDEN"
