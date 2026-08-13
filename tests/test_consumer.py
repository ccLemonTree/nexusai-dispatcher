import unittest

from dispatcher.consumer import RebalanceEpoch


class RebalanceEpochTest(unittest.TestCase):
    def test_old_work_stays_invalid_after_reassignment(self):
        state = RebalanceEpoch()
        state.finish()
        old_epoch = state.epoch

        self.assertTrue(state.valid(old_epoch))
        state.begin()
        state.finish()
        self.assertFalse(state.valid(old_epoch))
        self.assertTrue(state.valid(state.epoch))


if __name__ == "__main__":
    unittest.main()
