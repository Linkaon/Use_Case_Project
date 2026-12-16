import time

import jwt
import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from market_common.auth import AuthError, authenticate, create_token, decode_token, require_role


def test_token_contient_sub_roles_exp_et_pas_d_email():
    token = create_token("42", ["analyst"])
    claims = decode_token(token)
    assert claims["sub"] == "42" and claims["roles"] == ["analyst"] and claims["exp"] > time.time()
    assert "email" not in claims


def test_jeton_expire_refuse():
    token = create_token("1", ["admin"], ttl=-10)
    with pytest.raises(AuthError) as err:
        decode_token(token)
    assert err.value.status == 401 and "expiré" in err.value.detail


def test_jeton_modifie_refuse():
    token = create_token("1", ["analyst"])
    payload = jwt.decode(token, options={"verify_signature": False})
    payload["roles"] = ["admin"]  # tentative d'élévation de privilège
    forged = jwt.encode(payload, "une-autre-cle", algorithm="HS256")
    with pytest.raises(AuthError):
        decode_token(forged)


def test_refresh_token_inutilisable_comme_access():
    with pytest.raises(AuthError):
        decode_token(create_token("1", ["admin"], token_type="refresh"))


def test_cle_api_donne_un_compte_technique():
    principal = authenticate(None, "key-orders")
    assert principal.kind == "service" and principal.sub == "orders-svc" and principal.roles == ["service_account"]
    with pytest.raises(AuthError):
        authenticate(None, "mauvaise-cle")


@pytest.fixture
def client():
    app = FastAPI()

    @app.post("/v1/orders", dependencies=[Depends(require_role("admin", "service_account"))])
    def create():
        return {"ok": True}

    @app.post("/v1/stock/reserve",
              dependencies=[Depends(require_role("admin", "service_account", services={"orders-svc"}))])
    def reserve():
        return {"ok": True}

    return TestClient(app)


def bearer(*roles):
    return {"Authorization": f"Bearer {create_token('7', list(roles))}"}


def test_401_sans_jeton(client):
    assert client.post("/v1/orders").status_code == 401


def test_403_mauvais_role(client):
    assert client.post("/v1/orders", headers=bearer("analyst")).status_code == 403


def test_200_bon_role(client):
    assert client.post("/v1/orders", headers=bearer("admin")).status_code == 200


def test_moindre_droit_des_comptes_techniques(client):
    assert client.post("/v1/stock/reserve", headers={"X-API-Key": "key-orders"}).status_code == 200
    assert client.post("/v1/stock/reserve", headers={"X-API-Key": "key-catalog"}).status_code == 403
