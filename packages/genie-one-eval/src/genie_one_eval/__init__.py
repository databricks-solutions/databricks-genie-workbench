"""Genie One Eval: asks Genie One a known question set, grades the answers and
the path to them, and recommends context fixes to the people who own them.

See docs/docs/platform/genie-one-eval/ for the design.
"""

__version__ = "0.1.0"

__all__ = ["EvalTarget", "Observation", "RunConfig", "run_eval", "__version__"]


def __getattr__(name):
    # Lazy, so `import genie_one_eval` stays light and the targets can read __version__.
    if name == "RunConfig":
        from genie_one_eval.contracts.run import RunConfig

        return RunConfig
    if name == "Observation":
        from genie_one_eval.contracts.observation import Observation

        return Observation
    if name == "EvalTarget":
        from genie_one_eval.targets.base import EvalTarget

        return EvalTarget
    if name == "run_eval":
        from genie_one_eval.api import run_eval

        return run_eval
    raise AttributeError(name)
