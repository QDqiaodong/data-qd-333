import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import REF, exercise, fixture
from promotion import Promoter, Rejected


class PromotionTests(unittest.TestCase):
    def test_real_ref_stays_at_accepted_descendant(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp)), (True, ['target does not descend from the deployed commit',
                                                           'deployment ref differs from expected commit']))

    def test_missing_commit_or_invalid_ref_cannot_move_deployment(self):
        with TemporaryDirectory() as temp:
            repo = Path(temp)
            initial, descendant, _ = fixture(repo)
            service = Promoter(repo)
            with self.assertRaises(Rejected):
                service.promote(REF, initial, '0' * len(initial))
            with self.assertRaises(ValueError):
                service.promote('refs/heads/fixture', initial, descendant)
            self.assertEqual(service.read(REF), initial)
