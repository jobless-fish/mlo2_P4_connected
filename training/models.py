"""비교 실험용 모델 래퍼.

IsolationForest 는 정답 없이 '평소와 다른 블록'을 찾는 비지도 모델이라 predict_proba 가 없다.
다른 모델과 같은 지표·같은 threshold(기본 C.DEFAULT_THRESHOLD)로 비교할 수 있게 이상 점수를 0~1 확률처럼 바꿔 준다.
    decision_function < 0 (IsolationForest 가 이상이라 본 쪽) → 0.5 초과
"""
from __future__ import annotations

import numpy as np
from sklearn.base import BaseEstimator, ClassifierMixin
from sklearn.ensemble import IsolationForest


class IsolationForestScorer(ClassifierMixin, BaseEstimator):
    """fit 에 y 를 넘겨도 쓰지 않는다 (비지도)."""

    def __init__(self, n_estimators: int = 200, contamination="auto", sharpness: float = 20.0,
                 n_jobs: int | None = -1, random_state: int | None = None):
        self.n_estimators = n_estimators
        self.contamination = contamination
        self.sharpness = sharpness
        self.n_jobs = n_jobs
        self.random_state = random_state

    def fit(self, X, y=None):
        self.iso_ = IsolationForest(n_estimators=self.n_estimators, contamination=self.contamination,
                                    n_jobs=self.n_jobs, random_state=self.random_state).fit(X)
        self.classes_ = np.array([0, 1])
        self.n_features_in_ = self.iso_.n_features_in_
        return self

    def predict_proba(self, X):
        p = 1.0 / (1.0 + np.exp(np.clip(self.sharpness * self.iso_.decision_function(X), -50, 50)))
        return np.column_stack([1.0 - p, p])

    def predict(self, X):
        return (self.predict_proba(X)[:, 1] >= 0.5).astype(int)

    @property
    def feature_importances_(self):
        """나무들이 어느 특징으로 몇 번 나눴는지 비율 (참고용, 지도 모델의 중요도와 뜻이 다름)."""
        counts = np.zeros(self.n_features_in_)
        for tree, cols in zip(self.iso_.estimators_, self.iso_.estimators_features_):
            used = tree.tree_.feature[tree.tree_.feature >= 0]
            np.add.at(counts, np.asarray(cols)[used], 1)
        return counts / counts.sum() if counts.sum() else counts
