from rupe.tools.core import _both_currencies


def test_no_overlap_says_nothing():
    assert _both_currencies({"UYU": 3, "USD": 2}, 5) == ""


def test_overlap_gives_the_real_number():
    assert _both_currencies({"UYU": 49, "USD": 18}, 58) == "; 9 compras están en las dos monedas"
    assert _both_currencies({"UYU": 2, "USD": 1}, 2) == "; 1 compra está en las dos monedas"


def test_three_currencies_do_not_invent_a_number():
    assert _both_currencies({"UYU": 3, "USD": 2, "EUR": 1}, 5) == "; algunas compras están en más de una moneda"
