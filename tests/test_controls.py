import pandas as pd
import pytest

from finance_etl.transform import add_fx_amount_base, reconcile


def test_currency_tieout():
    data = pd.DataFrame(dict(entity=["A", "A"], currency=["USD", "EUR"], amount=[1.005, 2], date=["2026-01-01"] * 2))
    fx = pd.DataFrame(dict(date=["2026-01-01"], from_currency=["EUR"], rate=[1.25]))
    assert add_fx_amount_base(data, fx, "USD").amount_base.tolist() == [1.01, 2.5]
    with pytest.raises(ValueError):
        reconcile(data, data.assign(amount=[1.02, 1.99]))
    with pytest.raises(ValueError):
        add_fx_amount_base(data, pd.concat([fx, fx]), "USD")
