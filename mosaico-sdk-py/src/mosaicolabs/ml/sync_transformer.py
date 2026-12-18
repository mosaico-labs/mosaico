from typing import Any, Dict, Optional, Tuple

import numpy as np
import pandas as pd

from mosaicolabs.logging_config import get_logger

# Import the base classes from the parent __init__.py
from . import BaseEstimator, TransformerMixin
from .sync_policies.hold import SyncHold
from .sync_policy import SyncPolicy

logger = get_logger(__name__)


class SyncTransformer(BaseEstimator, TransformerMixin):
    """
    Stateful resampler for Mosaico DataFrames.

    This class aligns heterogeneous sensor streams onto a uniform time grid.
    It is designed to consume the windowed outputs of the `DataFrameExtractor`
    sequentially, maintaining internal state to ensure signal continuity across
    batch boundaries.

    ### Scikit-Learn Compatibility
    The class implements the standard `fit`/`transform` interface, making it
    fully compliant with Scikit-learn `Pipeline` and `FeatureUnion` objects.

    * **fit(X)**: Captures the initial timestamp from the first chunk to align
      the grid.
    * **transform(X)**: Executes the temporal resampling logic for a single
      DataFrame chunk and returns a dense DataFrame.
    * **fit_transform(X)**: Fits the transformer to the data and then transforms it.

    Key Features:

    * Fixed Frequency: Normalizes multi-rate sensors to a target FPS.
    * Stateful Persistence: Carries the last known sensor state into the next chunk.
    * Semantic Integrity: Correctly handles 'Late Arrivals' by yielding None for
      ticks preceding the first physical measurement.
    """

    def __init__(
        self,
        target_fps: float,
        policy: SyncPolicy = SyncHold(),
        timestamp_column="timestamp_ns",
    ):
        """
        Args:
            target_fps (float): The desired output frequency in Hz.
            policy (SyncPolicy): A strategy implementing the `SyncPolicy` protocol.
            timestamp_column (str): The column name containing the timestamp data.
        """
        self._period_ns: float = 1e9 / float(str(target_fps))
        self._policy: SyncPolicy = policy
        self._timestamp_column: str = timestamp_column

        # Internal state to bridge gaps between chunks
        self._last_values: Dict[str, Tuple[int, Any]] = {}
        self._origin_ns: Optional[int] = None
        self._tick: int = 0

    def fit(self, X: pd.DataFrame, y=None) -> "SyncTransformer":
        """
        Initializes the grid alignment based on the first observed timestamp.
        """
        if not X.empty and self._origin_ns is None:
            self._origin_ns = int(X[self._timestamp_column].iloc[0])

        if self._timestamp_column not in X.columns:
            raise ValueError(
                f"Unable to find time column '{self._timestamp_column}' in dataframe."
            )
        return self

    def transform(self, X: pd.DataFrame) -> pd.DataFrame:
        """
        Syncronizes a sparse DataFrame chunk into a dense, uniform DataFrame.

        Example: **Example with generic dataframe**
            ```python
            from mosaicolabs.ml import SyncTransformer, SyncHold

            # 5 Hz Target (200ms steps)
            transformer = SyncTransformer(target_fps=5, policy=SyncHold())

            # Define a sparse dataframe with two sensors:
            # `sensor_a` starts at 0, `sensor_b` arrives at 600ms
            sparse_data = {
                "timestamp_ns": [
                    0,
                    600_000_000,
                    900_000_000,
                    1_200_000_000,
                    1_500_000_000,
                ],
                "val1": [10.0, 11.0, None, 12.0, 13.0],
                "val2": [None, 1.0, 2.0, None, 3.0],
            }
            df = pd.DataFrame(sparse_data)
            dense_df = transformer.fit(df).transform(df)

            # Expected output
            # "timestamp_ns",   "sensor_a", "sensor_b"
            # 0,                10.0,       None        # <- avoid hallucination on `sensor_b`
            # 200_000_000,      10.0,       None        # <- avoid hallucination on `sensor_b`
            # 400_000_000,      10.0,       None        # <- avoid hallucination on `sensor_b`
            # 600_000_000,      11.0,       1.0
            # 800_000_000,      11.0,       1.0
            # 1_000_000_000,    11.0,       2.0
            # 1_200_000_000,    12.0,       2.0
            # 1_400_000_000,    12.0,       2.0
            ```

        Example: **Example with Mosaico dataframe**
            ```python
            # Obtain a dataframe with DataFrameExtractor
            from mosaicolabs import MosaicoClient, IMU, Image
            from mosaicolabs.ml import DataFrameExtractor, SyncTransformer

            with MosaicoClient.connect("localhost", 6726) as client:
                sequence_handler = client.sequence_handler("example_sequence")
                # Resample at 30Hz and fill the NaNs with a `Hold` policy
                sync_transformer = SyncTransformer(
                    target_fps = 30,
                ) # (1)!

                for df in DataFrameExtractor(sequence_handler).to_pandas_chunks(
                    topics = ["/front/imu", "/front/camera/image_raw"]
                ):
                    synched_df = sync_transformer.fit(df).transform(df)
                    # Do something with the synched dataframe
                    # ...
            ```

            1. Note: the `SyncTransformer` is created outside the chunk-related `for` loop: the transformer is
                a **stateful state-machine** designed to maintain signal continuity across independent data chunks.
        """
        if self._timestamp_column not in X.columns:
            raise ValueError(
                f"Unable to find time column '{self._timestamp_column}' in dataframe."
            )
        tstamp_grid = self._generate_grid(X=X)
        if len(tstamp_grid) == 0:
            # No output tick in this chunk, but its samples are still the
            # newest ones: carry them over so the next chunk does not fill
            # from an older value.
            for col in [c for c in X.columns if c != self._timestamp_column]:
                self._cache_last_value(X, col)
            return pd.DataFrame()

        dense_df = pd.DataFrame({self._timestamp_column: tstamp_grid})

        # Process each topic column independently
        for col in [c for c in X.columns if c != self._timestamp_column]:
            # Standard sparse extraction: drop NaNs to get real measurement events
            samples = X[[self._timestamp_column, col]].dropna()

            # Merge previous chunk's final state with current data
            s_ts, s_val = self._prepare_data(col, samples)

            if len(s_ts) == 0:
                dense_df[col] = np.full(len(tstamp_grid), None)
                continue

            # Cache the final state of this chunk for the next iteration.
            # This must stay after _prepare_data: that call prepends the
            # value cached by the previous chunk, so updating the cache
            # first would prepend this chunk's last sample instead.
            self._cache_last_value(X, col)

            # Delegate the mathematical resampling to the selected policy
            dense_df[col] = self._policy.apply(tstamp_grid, s_ts, s_val)

        return dense_df

    def reset(self):
        """Resets the internal temporal state and cached sensor values."""
        self._origin_ns = None
        self._tick = 0
        self._last_values = {}

    def _generate_grid(self, X: pd.DataFrame) -> np.ndarray:
        """Calculates the target nanosecond grid for the current chunk."""
        if X.empty:
            return np.array([], dtype=np.int64)

        X_tstamp = X[self._timestamp_column]
        if self._origin_ns is None:
            self._origin_ns = int(X_tstamp.iloc[0])

        chunk_end_ns = int(X_tstamp.iloc[-1])

        # We start exactly from the next expected tick to prevent drift
        grid = np.arange(
            self._tick,
            (chunk_end_ns - self._origin_ns + 0.5) / self._period_ns,
            dtype=np.int64,
        )
        grid = self._origin_ns + np.floor(grid * self._period_ns + 0.5).astype(np.int64)

        # Advance the pointer for the next chunk
        if len(grid) > 0:
            self._tick += len(grid)

        return grid

    def _cache_last_value(self, X: pd.DataFrame, col: str) -> None:
        """
        Records the last non-null sample of a column for the next chunk.

        A column with no non-null sample in this chunk keeps its previous
        carried value: an empty chunk or a chunk of only nulls must not
        overwrite the cache with null.
        """
        ts_col = self._timestamp_column
        valid = np.flatnonzero((X[col].notna() & X[ts_col].notna()).to_numpy())
        if len(valid) == 0:
            return  # keep the previous cached value
        i = valid[-1]
        self._last_values[col] = (int(X[ts_col].iat[i]), X[col].iat[i])

    def _prepare_data(
        self, col_name: str, samples: pd.DataFrame
    ) -> Tuple[np.ndarray, np.ndarray]:
        """
        Prepends the carried-over sample from the previous chunk to ensure continuity.
        """

        current_ts = samples[self._timestamp_column].to_numpy()
        current_val = samples.iloc[:, 1].to_numpy()

        if col_name in self._last_values:
            last_ts, last_val = self._last_values[col_name]

            s_ts = np.concatenate((np.atleast_1d(last_ts), current_ts))

            # Prevent numpy from flattening the last_val if it's an array itself
            # (which happens when the dataframe column dtype is 'object')
            if current_val.dtype == object:
                last_val_arr = np.empty(1, dtype=object)
                last_val_arr[0] = last_val
                s_val = np.concatenate((last_val_arr, current_val))
            else:
                s_val = np.concatenate((np.atleast_1d(last_val), current_val))
        else:
            s_ts = current_ts
            s_val = current_val

        return s_ts, s_val
