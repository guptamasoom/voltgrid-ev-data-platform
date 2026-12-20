"""VoltGrid data rule tests — pipeline logic ke chhote hisse."""


def recon_status(energy_kwh, rate, billed):
    if rate is None:
        return "NO_TARIFF"
    expected = round(energy_kwh * rate, 2)
    return "MATCH" if abs(billed - expected) <= 0.05 else "MISMATCH"


def gst_split(amount):
    return round(amount / 11, 2)


def test_recon_match():
    assert recon_status(31.5, 0.64, 20.16) == "MATCH"


def test_recon_mismatch():
    assert recon_status(31.5, 0.64, 19.53) == "MISMATCH"


def test_recon_no_tariff():
    assert recon_status(31.5, None, 20.16) == "NO_TARIFF"


def test_gst_split():
    assert gst_split(110.0) == 10.0
