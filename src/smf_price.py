"""SMF price and range: the direction model's chances, times the SMF - PTF gaps of similar past hours."""
import numpy as np
from scipy.sparse import csr_matrix
from sklearn.ensemble import ExtraTreesRegressor


class GapForest:
    """One forest for deficit hours, one for surplus hours; in balance SMF equals PTF."""

    def fit(self, X, direction, gap, weight):
        """direction: codes in DIRECTION_CLASSES order (0 deficit, 1 surplus, 2 balance)."""
        direction, gap, weight = (np.asarray(a) for a in (direction, gap, weight))
        self.parts_ = []
        for code in (0, 1):
            rows = np.flatnonzero(direction == code)
            rows = rows[np.argsort(gap[rows], kind="stable")]
            forest = ExtraTreesRegressor(200, min_samples_leaf=15, max_features=0.5, n_jobs=2, random_state=0)
            forest.fit(X.iloc[rows], gap[rows], sample_weight=weight[rows])
            leaves = self._leaves(forest, X.iloc[rows]).multiply(weight[rows][:, None]).tocsc()
            share = leaves.multiply(1 / np.maximum(leaves.sum(axis=0), 1e-12)).tocsr()
            self.parts_.append((forest, share.T.tocsr(), gap[rows]))
        return self

    @staticmethod
    def _leaves(forest, X):
        """Row x leaf matrix with a 1 for the leaf each row falls into, tree by tree."""
        start = np.cumsum([0] + [t.tree_.node_count for t in forest.estimators_])
        cols = forest.apply(X) + start[:-1]
        return csr_matrix((np.ones(cols.size), cols.ravel(), np.arange(0, cols.size + 1, cols.shape[1])),
                          shape=(len(X), start[-1]))

    def quantiles(self, X, proba, levels):
        """SMF - PTF at each level, one row per hour. levels: (hours, levels) array."""
        gaps = np.concatenate([g for *_, g in self.parts_] + [[0.0]])
        chance = [np.asarray((self._leaves(f, X) @ share).todense()) / len(f.estimators_) * proba[:, [code]]
                  for code, (f, share, _) in enumerate(self.parts_)] + [proba[:, [2]]]
        order = np.argsort(gaps, kind="stable")
        total = np.cumsum(np.hstack(chance)[:, order], axis=1)
        total /= total[:, -1:]
        at = [np.searchsorted(row, lv).clip(max=len(gaps) - 1) for row, lv in zip(total, levels)]
        return gaps[order][np.array(at)]
