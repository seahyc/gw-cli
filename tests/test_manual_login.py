from unittest.mock import Mock, patch

import pytest

from gw import auth


@pytest.mark.parametrize("pasted", [
    "http://localhost:8080/?state=abc&code=4%2F0AXyz&scope=openid",
    "4/0AXyz",
])
def test_manual_exchange_accepts_localhost_url_or_bare_code(pasted):
    flow = Mock()
    with patch.object(auth, "_finalize_credentials", return_value=("creds", "a@b.com")):
        assert auth.exchange_manual_response(flow, pasted) == ("creds", "a@b.com")
    flow.fetch_token.assert_called_once_with(code="4/0AXyz")


def test_manual_exchange_rejects_error_and_missing_code():
    for pasted in ("http://localhost:8080/?error=access_denied", "http://localhost:8080/?state=x"):
        with pytest.raises(ValueError):
            auth.exchange_manual_response(Mock(), pasted)
