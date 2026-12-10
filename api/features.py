"""특징 열 목록.

기획서상 특징 목록의 원본은 ① 파트의 training/features.py다.
그 파일이 나오면 아래 FEATURES를 거기서 import하도록 바꾼다:

    from training.features import FEATURES
"""

FEATURES: list[str] = [f"E{i}" for i in range(1, 30)]  # E1 ~ E29, 이 순서가 모델 입력 순서
