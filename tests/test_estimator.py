"""Small analytical cases with expectations independent of the estimator."""

import unittest

import numpy as np
from scipy.sparse import csr_matrix

from reproduction.estimator import AXES, estimate, kernel, spatial_matrix, time_matrix
from reproduction.figures import hourly_profile
from reproduction.pipeline import event_row


def empty_counts(n):
    return {
        axis: {method: np.zeros((n, len(bins))) for method in ("bbox", "exact")}
        for axis, (bins, _, _) in AXES.items()
    }


class KernelTests(unittest.TestCase):
    def test_normalization_shape_and_support(self):
        x = np.linspace(-1, 1, 10001)
        for kind, peak, halfway in [("epanechnikov", 0.75, 0.5625), ("quartic", 15 / 16, 135 / 256)]:
            with self.subTest(kind=kind):
                self.assertAlmostEqual(np.trapezoid(kernel(x, 1, kind), x), 1, places=7)
                np.testing.assert_allclose(
                    kernel([-101, -100, -50, 0, 50, 100, 101], 100, kind),
                    [0, 0, halfway, peak, halfway, 0, 0],
                )

    def test_invalid_parameters(self):
        for bandwidth in (0, -1, np.nan, np.inf):
            with self.subTest(bandwidth=bandwidth), self.assertRaises(ValueError):
                kernel(0, bandwidth)
        with self.assertRaises(ValueError):
            kernel(0, 100, "unknown")
        with self.assertRaises(ValueError):
            spatial_matrix(csr_matrix((1, 1)), bandwidth=101)

    def test_calendar_gaps_and_midnight(self):
        annual, _ = time_matrix([2012, 2014, 2017], 3, False)
        self.assertAlmostEqual(annual[0, 1], 0.75 * (1 - (2 / 3) ** 2) / 3)
        self.assertEqual(annual[1, 2], 0)
        hourly, _ = time_matrix(np.array([0, 22, 23], dtype=np.uint8), 2, True)
        np.testing.assert_array_equal(hourly[0], [0.375, 0, 0.28125])
        np.testing.assert_array_equal(hourly, hourly.T)
        with self.assertRaises(ValueError):
            time_matrix([0, 24], 2, True)


class EstimateTests(unittest.TestCase):
    def test_product_kernel_with_implicit_diagonal_and_disconnected_road(self):
        # Ordinary CSR construction drops zero distances on the diagonal.
        distances = csr_matrix([[0, 50, 0], [50, 0, 0], [0, 0, 0]])
        counts = empty_counts(3)
        counts["hour"]["exact"][0, 23] = 2
        counts["hour"]["exact"][1, 0] = 3
        counts["hour"]["exact"][2, 0] = 100
        result, metrics = estimate(distances, counts)

        for stage, peak, half in [("corrected", 0.75, 0.5625), ("paper", 15 / 16, 135 / 256)]:
            # At lixel 0, midnight receives two events one hour away on the
            # same road and three simultaneous events 50 metres away.
            values = result["hour"]["stages"][stage]
            self.assertAlmostEqual(values[0, 0], (2 * peak * half + 3 * half * peak) / 200)
            self.assertAlmostEqual(values[0, 22], 2 * peak * half / 200)
            self.assertEqual(values[0, 2], 0)
            self.assertAlmostEqual(values[2, 0], 100 * peak**2 / 200)
        self.assertEqual(distances.nnz, 2, "Weighting must not modify the shared distance cache")
        self.assertIsNone(metrics["year"]["formula_only_change_on_original_cells_percent"])

    def test_correction_stages_and_output_mask_are_independent(self):
        distances = csr_matrix([[0, 90], [90, 0]])
        counts = empty_counts(2)
        counts["hour"]["bbox"][0, 8] = 1
        counts["hour"]["exact"][1, 8] = 1
        result, _ = estimate(distances, counts)
        full, saved = result["hour"]["full_stages"], result["hour"]["stages"]
        self.assertAlmostEqual(full["baseline"][1, 8], 0.75**2 / 200)
        self.assertAlmostEqual(full["formula"][1, 8] / full["baseline"][1, 8], 0.19)
        self.assertEqual(full["formula"][0, 9], 0)
        self.assertGreater(full["corrected"][1, 9], 0)
        self.assertEqual(saved["baseline"][1, 8], 0)
        self.assertGreater(saved["corrected"][0, 8], 0)

    def test_profile_compares_full_fields_and_respects_viewport(self):
        full = np.zeros((2, 24))
        full[0, [9, 16, 17]] = [2, 3, 1]
        full[1, 0] = 100
        hour = {
            "stages": {"baseline": np.zeros_like(full)},
            "full_stages": {"baseline": full, "corrected": full / 2},
        }
        profile = hourly_profile(hour, [0])
        for stage in ("baseline", "corrected"):
            self.assertEqual(profile[stage + "_peak_hour"], 16)
            self.assertEqual(profile[stage + "_evening_15_17_vs_morning_8_10"], 2)

    def test_event_quality_preserves_annual_data_without_a_valid_hour(self):
        row = dict(collision_id="1", crash_date="2014-01-01", longitude="-73.96", latitude="40.76")
        for clock in ("24:00", "12:60", "", None):
            with self.subTest(clock=clock):
                event = event_row(dict(row, crash_time=clock))
                self.assertEqual(event[2:5], (None, 2014, None))
                self.assertIsNotNone(event[5])
                self.assertEqual(event[6], "invalid_time")
        self.assertEqual(event_row(dict(row, crash_time="0:01"))[4], 0)
        self.assertEqual(event_row(dict(row, latitude=""))[5:], (None, "missing_coordinates"))
        self.assertEqual(event_row(dict(row, longitude="0"))[5:], (None, "outside_study_region"))
