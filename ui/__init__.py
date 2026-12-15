"""SWEEP web UI (v1): a FastAPI backend over sweep.py and the sweep_ctl tables, plus a plain-HTML frontend.

The UI never imports engine internals for writes: every action is a whitelisted `python3 sweep.py ...` command
(see ui/actions.py). Reads go through the same psql helpers the CLI uses, read-only.
"""
