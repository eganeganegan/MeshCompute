import unittest
from energy_thermal import integrate_power


def sample(t, watts=10, kind="measured"):
    return {"sampled_at_unix_ms": t,
            "power_watts": {"kind": kind, "value": [{"id": "package", "value": watts}]}}


class IntegrationTests(unittest.TestCase):
    def test_units_interpolation_and_no_domain_sum(self):
        self.assertEqual(integrate_power([sample(0, 10), sample(1000, 30)], "package", 250, 750, 1500), 10)

    def test_missing_unmeasured_clock_reset_and_gaps_stay_unknown(self):
        for readings in ([sample(0), sample(1000, kind="estimated")],
                         [sample(1000), sample(0)], [sample(0), sample(5000)]):
            self.assertIsNone(integrate_power(readings, "package", 250, 750, 1500))
        self.assertIsNone(integrate_power([sample(0), sample(1000)], "unknown", 250, 750, 1500))
        self.assertIsNone(integrate_power([sample(0), sample(1000)], "package", 0, 1500, 1500))


if __name__ == "__main__":
    unittest.main()
