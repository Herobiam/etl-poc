"""Mock reference data API for the goAML ETL POC.

Serves currency FX rates used to normalise transaction amounts to the
reporting currency (NAD) before the CTR threshold is applied.
"""

from fastapi import FastAPI

app = FastAPI(title="goAML Reference API (mock)")

# Static FX rates (units of currency per 1 NAD) - POC only.
# NAD is pegged 1:1 with ZAR.
_FX_RATES = {
    "NAD": 1.00,
    "ZAR": 1.00,
    "USD": 0.054,
    "EUR": 0.050,
    "GBP": 0.043,
    "KES": 7.00,
    "NGN": 85.40,
}


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/fx-rates")
def fx_rates() -> dict:
    return {
        "base": "NAD",
        "rates": _FX_RATES,
    }
