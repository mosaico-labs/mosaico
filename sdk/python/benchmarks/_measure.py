import time
from typing import Any, Callable, Dict, List, Optional, Tuple

ROUNDS = 3

WARMUP_ROUNDS = 1

Setup = Callable[[], Tuple[Tuple[Any, ...], Dict[str, Any]]]


class Measure:
    def __init__(self, benchmark: Any) -> None:
        self._benchmark = benchmark

    def __call__(
        self,
        target: Callable[..., Any],
        rows: int,
        setup: Optional[Setup] = None,
    ) -> Any:
        cpu_s: List[float] = []

        def measured(*args: Any, **kwargs: Any) -> Any:
            start = time.process_time()
            try:
                return target(*args, **kwargs)
            finally:
                cpu_s.append(time.process_time() - start)

        result = self._benchmark.pedantic(
            measured,
            setup=setup,
            rounds=ROUNDS,
            warmup_rounds=WARMUP_ROUNDS,
        )
        self._benchmark.extra_info["rows"] = rows
        self._benchmark.extra_info["cpu_s"] = cpu_s[
            WARMUP_ROUNDS : WARMUP_ROUNDS + ROUNDS
        ]
        return result
