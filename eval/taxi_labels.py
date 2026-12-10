"""What should happen in each replayed NYC taxi month, and what a competent engineer would have done.

Written from the files themselves (their schemas, row counts and values) and public history, before any replay,
so the replay is scored against them rather than tuned to them. A month that isn't listed should be quiet.

kind: fix       a contract-preserving SQL change exists; golden is it, and a fix must produce exactly its output
      escalate  no SQL change can honestly restore the contract; golden is the re-onboarding a person would do
      anomaly   the data is right but differs sharply from history; the right move is to alert, then accept it
root: the pipeline where the incident should open
"""
LABELS: dict[str, dict] = {}
